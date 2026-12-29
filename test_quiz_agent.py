"""Offline end-to-end smoke tests; no Google credentials or production DB."""
import os,tempfile,time,csv,io,re,unittest
from pathlib import Path
TEMPDIR=tempfile.TemporaryDirectory()
os.environ['QUIZ_DB']=str(Path(TEMPDIR.name)/'test.db')
os.environ['ADMIN_KEY']='testing-only-key'
os.environ['COOKIE_SECURE']='0'
os.environ.pop('GSHEET_ID',None)
os.environ.pop('GOOGLE_SA_JSON',None)
import app as qa
from fastapi.testclient import TestClient

class TestQuiz(unittest.TestCase):
    def test_workflow(self):
        with TestClient(qa.app) as teacher, TestClient(qa.app) as student:
            self.assertEqual(teacher.get('/admin').url.path,'/admin/login')
            self.assertEqual(teacher.post('/admin/login',data={'key':'testing-only-key'}).status_code,200)
            html=teacher.get('/admin').text
            ct=re.search(r'name="csrf" value="([^"]+)"',html)[1]
            def action(action_name,**fields):
                data={'action':action_name,'csrf':ct,**fields}
                return teacher.post('/admin/action',data=data,follow_redirects=False)
            self.assertEqual(action('course',title='Професійний Python',term='2026/1').status_code,303)
            cid=qa.query('SELECT id FROM courses')[0]['id']
            self.assertEqual(action('group',course=cid,grp='ФЕП-31').status_code,303)
            gid=qa.query('SELECT id FROM groups')[0]['id']
            self.assertEqual(action('student',course=cid,gid=gid,surname='Тестовий',name='Студент').status_code,303)
            code_resp=action('codes',course=cid)
            self.assertEqual(code_resp.status_code,200)
            code=list(csv.reader(io.StringIO(code_resp.content.decode('utf-8-sig'))))[1][-1]
            self.assertEqual(action('bulk_banks',course=cid,pattern='Prof_Python').status_code,303)
            tomorrow=(qa.datetime.now(qa.KYIV)+qa.timedelta(days=1)).date().isoformat()
            planned=action('test',course=cid,kind='lecture',lecture=1,count=30,duration=15,date=tomorrow,start='09:00',end='10:00',groups=gid,mode='strict')
            self.assertEqual(planned.status_code,303)
            self.assertEqual(action('test',course=cid,kind='K1',lecture=1,count=30,duration=30,date=tomorrow,start='10:00',end='11:00',groups=gid,mode='strict').status_code,400)
            retake=action('test',course=cid,kind='K1',lecture=1,count=30,duration=30,date=tomorrow,start='10:00',end='11:00',groups=gid,mode='strict',retake_lectures=','.join(map(str,range(1,11))))
            self.assertEqual(retake.status_code,303)
            self.assertEqual(qa.query("SELECT count FROM tests WHERE kind='K1'")[0]['count'],50)
            ktid=qa.query("SELECT id FROM tests WHERE kind='K1'")[0]['id']
            sid=qa.query('SELECT id FROM students')[0]['id']
            self.assertEqual(action('grant',course=cid,test=ktid,student=sid).status_code,303)
            with qa.db(True) as c:
                bank=c.execute('SELECT * FROM banks WHERE course=? AND lecture=1',(cid,)).fetchone()
                import json
                snapshot=json.dumps([{'lecture':1,'filename':bank['filename'],'count':30,'questions':json.loads(bank['questions'])}])
                tid=c.execute('INSERT INTO tests(course,lecture,kind,start,end,duration,count,bank_snapshot,label,created) VALUES(?,?,?,?,?,?,?,?,?,?)',(cid,1,'lecture',time.time()-60,time.time()+1000,15,30,snapshot,'Тест 1',time.time())).lastrowid
                c.execute('INSERT INTO allowed_groups VALUES(?,?)',(tid,gid))
            self.assertEqual(student.post('/start',data={'test':tid,'surname':'Тестовий','name':'Студент','grp':'ФЕП-32','code':code}).status_code,403)
            self.assertEqual(len(qa.query('SELECT * FROM mismatches')),1)
            result=student.post('/start',data={'test':tid,'surname':'Тестовий','name':'Студент','grp':'ФЕП-31','code':code})
            self.assertEqual(result.status_code,200); url=result.url.path; aid=url.split('/')[-1]
            a=qa.query('SELECT * FROM attempts WHERE id=?',(aid,))[0]
            qs=json.loads(a['qset'])
            self.assertNotIn('Prav_vid',result.text)
            self.assertEqual(result.text.count('name="choice"'),4)
            self.assertEqual(teacher.get(url).status_code,403)
            self.assertEqual(student.post('/answer/'+aid,data={'csrf':'invalid','idx':0,'choice':0}).status_code,403)
            self.assertEqual(student.post('/answer/'+aid,data={'csrf':a['csrf'],'idx':1,'choice':0}).status_code,409)
            for idx in range(30):
                a=qa.query('SELECT * FROM attempts WHERE id=?',(aid,))[0]
                if idx==a['presence_at']:
                    page=student.get(url)
                    self.assertIn('Перевірка присутності',page.text)
                    a=qa.query('SELECT * FROM attempts WHERE id=?',(aid,))[0]
                    presence=json.loads(a['presence_code'])
                    resp=student.post('/presence/'+aid,data={'csrf':a['csrf'],'choice':presence['target']})
                    self.assertEqual(resp.status_code,200)
                else: student.get(url)
                resp=student.post('/answer/'+aid,data={'csrf':a['csrf'],'idx':idx,'choice':qs[idx]['correct']})
                self.assertEqual(resp.status_code,200)
            a=qa.query('SELECT * FROM attempts WHERE id=?',(aid,))[0]
            self.assertEqual(a['score'],30);self.assertEqual(a['status'],'completed');self.assertEqual(a['presence_status'],'passed')
            self.assertEqual(len(qa.query('SELECT * FROM answers')),30)
            self.assertEqual(student.post('/start',data={'test':tid,'surname':'Тестовий','name':'Студент','grp':'ФЕП-31','code':code}).status_code,409)
            self.assertIn('30',teacher.get('/admin/matrix/'+str(cid)).text)
            self.assertIn('ФЕП-31',teacher.get('/admin/matrix/'+str(cid)).text)
            self.assertIn('ResponseSeconds',teacher.get('/admin/timing/'+str(cid)).text)
            self.assertEqual(teacher.get('/admin?course='+str(cid)).status_code,200)
            with qa.db() as c:
                b=c.execute('SELECT * FROM banks ORDER BY lecture').fetchall()
                self.assertEqual(sum(n for _,n in qa.by_counts(b,'K1',1,50,'balanced')),50)
                self.assertEqual([n for _,n in qa.by_counts(b[:10],'K1',1,50,'strict')],[5]*10)
            # New attempt, expired server-side before any response.
            with qa.db(True) as c:
                tid2=c.execute('INSERT INTO tests(course,lecture,kind,start,end,duration,count,bank_snapshot,label,created) VALUES(?,?,?,?,?,?,?,?,?,?)',(cid,1,'lecture',time.time()-60,time.time()+1000,15,30,snapshot,'Тест 2',time.time())).lastrowid
                c.execute('INSERT INTO allowed_groups VALUES(?,?)',(tid2,gid))
            response=student.post('/start',data={'test':tid2,'surname':'Тестовий','name':'Студент','grp':'ФЕП-31','code':code})
            aid2=response.url.path.split('/')[-1]
            with qa.db(True) as c: c.execute('UPDATE attempts SET deadline=? WHERE id=?',(time.time()-1,aid2))
            self.assertIn('Тест завершено',student.get('/quiz/'+aid2).text)
            self.assertEqual(qa.query('SELECT status FROM attempts WHERE id=?',(aid2,))[0]['status'],'expired')
if __name__=='__main__': unittest.main()
