"""CLI integration tests. Only connect to a new, loopback-only Docker container."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

import psycopg2


def docker(*args, **kwargs):
    return subprocess.check_output(['docker', *args], text=True, **kwargs).strip()


class ImportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        migrations = sorted(Path(os.environ['DRIZZLE_DIR']).glob('[0-9]*.sql'))
        if not migrations:
            raise ValueError('DRIZZLE_DIR must contain the Nation SQL migrations')
        container = docker('run', '--rm', '-d', '-e', 'POSTGRES_HOST_AUTH_METHOD=trust',
                           '-p', '127.0.0.1::5432', 'postgres:17')
        cls.addClassCleanup(docker, 'stop', container)
        port = docker('port', container, '5432/tcp').split(':')[-1]
        for _ in range(100):
            try:
                cls.db = psycopg2.connect(host='127.0.0.1', hostaddr='127.0.0.1',
                                          port=port, user='postgres',
                                          dbname='postgres', connect_timeout=2)
                break
            except psycopg2.OperationalError:
                time.sleep(.1)
        else:
            raise RuntimeError('Disposable PostgreSQL did not start')
        cls.addClassCleanup(cls.db.close)
        cls.db.autocommit = True
        cls.env = dict(PG_HOST='127.0.0.1', PG_PORT=port, PG_USER='postgres',
                       PG_DBNAME='postgres', PG_PASSWORD='')
        for migration in migrations:
            docker('exec', '-i', container, 'psql', '-Xq1', '-v', 'ON_ERROR_STOP=1',
                   '-U', 'postgres', '-c', 'SET client_min_messages = warning', '-f', '-', input=migration.read_text())
        with cls.db.cursor() as cur:
            cur.execute("""
                INSERT INTO orgs (id,name,is_active,org_type) VALUES (101,'Test',true,'ao');
                INSERT INTO locations (id,org_id,name,is_active) VALUES (102,101,'Test',true);
                INSERT INTO users (id,email)
                SELECT n, 'test' || n || '@example.invalid' FROM generate_series(1,4) n;
            """)

    def setUp(self):
        self.cur = self.db.cursor()
        self.addCleanup(self.cur.close)
        self.cur.execute('DELETE FROM event_instances')
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.csv = self.folder / 'test.csv'
        self.csv.write_text('org_id,location_id,start_date,user_id,post_type\n'
                            '101,102,2020-01-01,1,Q\n101,102,2020-01-01,2,Co-Q\n'
                            '101,102,2020-01-01,3,\n')

    def invoke(self, *args, success=True, python_args=()):
        result = subprocess.run([sys.executable, *python_args,
                                 Path(__file__).resolve().with_name('import_backblasts.py'),
                                 '--input_csv', self.csv, *args], cwd=self.folder,
                                env=self.env, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode == 0, success, result.stdout + result.stderr)
        return result.stdout

    def snapshot(self):
        result = []
        for table in ('event_instances', 'attendance'):
            self.cur.execute(f'SELECT * FROM {table} ORDER BY id')
            result.append(self.cur.fetchall())
        return result

    def test_rollback_commit_repeat_and_backout(self):
        self.cur.execute("""
            INSERT INTO event_instances (org_id,location_id,is_active,highlight,start_date,name)
            VALUES (101,102,true,false,'2019-01-01','Unrelated') RETURNING id
        """)
        self.cur.execute('INSERT INTO attendance (user_id,event_instance_id,is_planned) VALUES (1,%s,true)',
                         self.cur.fetchone())
        original = self.snapshot()
        self.invoke()
        self.assertEqual(self.snapshot(), original)
        self.assertFalse(list(self.folder.glob('*.sql')))
        self.invoke('--commit')
        before = self.snapshot()
        self.cur.execute("SELECT pax_count FROM event_instances WHERE start_date = '2020-01-01'")
        self.assertEqual(self.cur.fetchall(), [(3,)])
        self.cur.execute('SELECT user_id,attendance_type,is_planned FROM attendance WHERE NOT is_planned ORDER BY user_id')
        self.assertEqual(self.cur.fetchall(), [(1,'q',False),(2,'co_q',False),(3,'pax',False)])
        self.invoke('--commit', success=False)
        self.assertEqual(self.snapshot(), before)
        sql, = self.folder.glob('*.sql')
        self.cur.execute(sql.read_text())
        self.assertEqual(self.snapshot(), original)

    def test_scheduled_and_actual_conflicts(self):
        self.cur.execute("""
            INSERT INTO event_instances (org_id,location_id,is_active,highlight,start_date,start_time,name)
            VALUES (101,102,true,false,'2020-01-01','0530','Scheduled') RETURNING id
        """)
        event = self.cur.fetchone()[0]
        for planned in (True, False):
            self.cur.execute("""INSERT INTO attendance (user_id,event_instance_id,is_planned,attendance_type)
                                VALUES (1,%s,%s,'q')""", (event, planned))
            before = self.snapshot()
            self.assertIn('operator review', self.invoke('--commit', success=False))
            self.assertEqual(self.snapshot(), before)
            self.assertFalse(list(self.folder.glob('*.sql')))

    def test_backout_refuses_later_attendance(self):
        self.invoke('--commit')
        self.cur.execute('INSERT INTO attendance (user_id,event_instance_id,is_planned) '
                         'SELECT 4,id,true FROM event_instances')
        before = self.snapshot()
        sql, = self.folder.glob('*.sql')
        with self.assertRaises(psycopg2.Error):
            self.cur.execute(sql.read_text())
        self.cur.execute('ROLLBACK')
        self.assertEqual(self.snapshot(), before)

    def test_backout_refuses_edited_workout(self):
        self.invoke('--commit')
        self.cur.execute("UPDATE event_instances SET name = 'Edited'")
        before = self.snapshot()
        sql, = self.folder.glob('*.sql')
        with self.assertRaisesRegex(psycopg2.Error, 'Workout changed'):
            self.cur.execute(sql.read_text())
        self.assertEqual(self.snapshot(), before)

    def test_conflicting_csv_groups_roll_back_together(self):
        self.csv.write_text('org_id,location_id,start_date,user_id,post_type,name\n'
                            '101,102,2020-01-01,1,Q,First\n'
                            '101,102,2020-01-01,2,Q,Other\n')
        self.assertIn('operator review', self.invoke('--commit', success=False))
        self.assertEqual(self.snapshot(), [[], []])
        self.assertFalse(list(self.folder.glob('*.sql')))

    def test_publication_error_reports_committed_data(self):
        simulate_failure = (
            "import runpy, sys, unittest.mock; sys.argv.pop(0); "
            "unittest.mock.patch('os.rename', side_effect=OSError('test')).start(); "
            "runpy.run_path(sys.argv[0], run_name='__main__')"
        )
        output = self.invoke('--commit', success=False, python_args=('-c', simulate_failure))
        pending, = self.folder.glob('*.sql.pending')
        self.assertIn('COMMITTED', output)
        self.assertIn(str(pending), output)
        self.assertNotIn('Import failed', output)
        self.assertEqual(len(self.snapshot()[1]), 3)
        self.cur.execute(pending.read_text())
        self.assertEqual(self.snapshot(), [[], []])

    def test_moved_inactive_slot(self):
        self.cur.execute("""
            INSERT INTO event_instances (org_id,location_id,is_active,highlight,start_date,series_slot_date,name)
            VALUES (101,102,false,false,'2020-01-02','2020-01-01','Moved')
        """)
        before = self.snapshot()
        self.assertIn('operator review', self.invoke('--commit', success=False))
        self.assertEqual(self.snapshot(), before)

    def test_concurrent_writer_blocks_import(self):
        self.cur.execute('BEGIN')
        try:
            self.cur.execute('LOCK TABLE event_instances IN ROW EXCLUSIVE MODE')
            self.assertIn('could not obtain lock', self.invoke('--commit', success=False))
        finally:
            self.cur.execute('ROLLBACK')
        self.assertEqual(self.snapshot(), [[], []])
