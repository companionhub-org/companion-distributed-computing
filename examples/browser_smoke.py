"""Optional browser acceptance test; requires playwright and local Chromium."""
import argparse, json, os, sys, tempfile, threading, time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from distributed.api import Client,make_server
from distributed.state import State
from distributed.compute import execute

def main():
    from playwright.sync_api import sync_playwright
    p=argparse.ArgumentParser();p.add_argument('--chromium',default=os.getenv('CHROMIUM_PATH','/usr/bin/chromium'));p.add_argument('--output',default='evidence/browser.json');a=p.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        state=State(Path(tmp)/'test.db'); server=make_server(state,'127.0.0.1',0,'review-admin',worker_token='review-worker',read_token='review-reader')
        thread=threading.Thread(target=server.serve_forever);thread.start();url=f'http://127.0.0.1:{server.server_port}'
        try:
            worker=Client(url,'review-worker');worker.call('/api/register',dict(node='browser-test',name='Browser test worker',slots=1,cpus=1,memory_mb=0))
            with sync_playwright() as pw:
                browser=pw.chromium.launch(executable_path=a.chromium,headless=True,args=['--no-sandbox']);page=browser.new_page();errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
                page.goto(url);page.locator('#token').fill('review-admin');page.locator('#auth').evaluate('(f)=>f.requestSubmit()');page.wait_for_function("document.querySelector('#connection').textContent.includes('Live')")
                page.locator('#kind').select_option('primes');page.locator('#size').fill('100');page.locator('#chunk').fill('50');page.locator('#submit').evaluate('(f)=>f.requestSubmit()');page.wait_for_function("document.querySelector('#notice').textContent.includes('Submitted')")
                for _ in range(2):
                    t=worker.call('/api/claim',dict(node='browser-test',count=1))['tasks'][0];worker.call('/api/complete',dict(node='browser-test',task_id=t['id'],token=t['token'],result=execute(t['kind'],t['args'])))
                page.wait_for_function("document.querySelector('#jobs').textContent.includes('done') && document.querySelector('#jobs').textContent.includes('25')")
                page.locator('#submit').evaluate('(f)=>f.requestSubmit()');page.wait_for_function("document.querySelector('#jobs').textContent.includes('running')")
                page.on('dialog',lambda d:d.accept());page.get_by_role('button',name='Cancel',exact=True).click();page.wait_for_function("document.querySelector('#jobs').textContent.includes('cancelled')")
                page.locator('#token').fill('review-reader');page.locator('#auth').evaluate('(f)=>f.requestSubmit()');page.wait_for_timeout(1400);page.locator('#submit').evaluate('(f)=>f.requestSubmit()');page.wait_for_function("document.querySelector('#notice').textContent.includes('403')")
                assert not errors,errors
                version=browser.version;browser.close()
            report={'ok':True,'browser':version,'checks':['login','submit','worker results visible','cancel','read-only authorization','no JavaScript page errors'],'note':'Browser uses actual HTTP coordinator, test driver completes tasks via worker API; not multi-host.'}
            Path(a.output).write_text(json.dumps(report,indent=2)+'\n');print(report)
        finally:server.shutdown();thread.join();server.server_close();state.db.close()
if __name__=='__main__':main()
