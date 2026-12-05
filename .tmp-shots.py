import json, os, sys
from playwright.sync_api import sync_playwright

BASE = 'http://127.0.0.1:8899'
OUT = r'C:\tmp'
os.makedirs(OUT, exist_ok=True)

PAGES = [
    ('logs', '/service-logs'),
    ('nodes', '/nodes'),
    ('ws', '/workspaces'),
    ('perms', '/permissions'),
]


def login(page):
    page.goto(BASE + '/login', wait_until='domcontentloaded')
    page.wait_for_selector('input[placeholder="账号"]', timeout=20000)
    page.fill('input[placeholder="账号"]', 'admin')
    page.fill('input[placeholder="口令"]', 'Dfc#Admin2026')
    page.click('button.submit')
    page.wait_for_url(lambda u: '/login' not in u, timeout=30000)
    page.wait_for_timeout(1200)


def measure(page):
    return page.evaluate("""() => {
        const de = document.documentElement;
        const body = document.body;
        const wide = [];
        document.querySelectorAll('*').forEach((el) => {
          const r = el.getBoundingClientRect();
          if (r.width > 0 && (r.right > de.clientWidth + 1 || r.left < -1)) {
            const cls = (el.className && typeof el.className === 'string') ? el.className : '';
            wide.push(el.tagName.toLowerCase() + '.' + cls.split(' ').slice(0, 2).join('.') + ' @' + Math.round(r.left) + '..' + Math.round(r.right));
          }
        });
        return {
          scrollWidth: de.scrollWidth,
          clientWidth: de.clientWidth,
          bodyScroll: body.scrollWidth,
          overflowers: wide.slice(0, 8),
        };
    }""")


def run(width, height, tag):
    results = {}
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel='chrome', headless=True)
        ctx = browser.new_context(viewport={'width': width, 'height': height}, device_scale_factor=1)
        page = ctx.new_page()
        logs = []
        page.on('console', lambda m: logs.append(f'{m.type}: {m.text}') if m.type in ('error', 'warning') else None)
        page.on('pageerror', lambda e: logs.append(f'pageerror: {e}'))
        login(page)
        for name, path in PAGES:
            page.goto(BASE + path, wait_until='domcontentloaded')
            page.wait_for_timeout(2200)
            if name == 'perms':
                # 默认是「用户」页签；矩阵在「模块权限」页签里
                try:
                    page.click('.el-tabs__item:has-text("模块权限")')
                    page.wait_for_timeout(1400)
                except Exception as e:
                    logs.append(f'perms tab click failed: {e}')
            if name == 'ws':
                rows = page.locator('.el-table__body tr').count()
            shot = os.path.join(OUT, f'ui-{name}-{tag}.png')
            page.screenshot(path=shot, full_page=False)
            results[name] = {'shot': shot, 'measure': measure(page)}
            if name == 'ws':
                results[name]['actions'] = page.evaluate('''() => {
                    const b = document.querySelector('.row-actions.op-icons');
                    const ic = document.querySelector('.op-icon');
                    const dd = document.querySelector('.op-icons .el-dropdown');
                    const box = (el) => el ? {w: Math.round(el.getBoundingClientRect().width), h: Math.round(el.getBoundingClientRect().height)} : null;
                    return {row: box(b), icon: box(ic), dropdown: box(dd)};
                }''')
                results[name]['table'] = page.evaluate('''() => {
                    const w = document.querySelector('.el-table__body-wrapper');
                    return w ? {scrollWidth: w.scrollWidth, clientWidth: w.clientWidth} : null;
                }''')
            if name == 'logs':
                try:
                    page.locator('.component-cell').first.click()
                    page.wait_for_timeout(2600)
                    results['logs_panel'] = page.evaluate('''() => {
                        const q = (s) => !!document.querySelector(s);
                        const pre = document.querySelector('.raw-pre');
                        return {srcBar: q('.src-bar'), capStrip: q('.cap-strip'),
                                capNote: q('.cap-note'), rows: document.querySelectorAll('.svc-log-table .el-table__body tr').length};
                    }''')
                    card = page.locator('.logs-card')
                    card.scroll_into_view_if_needed()
                    page.wait_for_timeout(600)
                    page.screenshot(path=os.path.join(OUT, f'ui-logs-panel-{tag}.png'), full_page=False)
                    exp = page.locator('.svc-log-table .el-table__expand-icon')
                    if exp.count():
                        exp.first.click()
                        page.wait_for_timeout(800)
                        results['logs_panel']['rawExpanded'] = page.locator('.raw-pre').count() > 0
                        page.screenshot(path=os.path.join(OUT, f'ui-logs-raw-{tag}.png'), full_page=False)
                except Exception as e:
                    logs.append(f'logs panel failed: {e}')
            if name == 'nodes':
                # 抽屉：点第一行「详情」，确认 1080px 宽度与信息分层
                try:
                    page.locator('.el-table__body tr').first.hover()
                    page.locator('.el-table__body tr').first.locator('button:has-text("详情")').click()
                    page.wait_for_timeout(1800)
                    page.screenshot(path=os.path.join(OUT, f'ui-nodes-drawer-{tag}.png'), full_page=False)
                    dw = page.evaluate("""() => {
                        const el = document.querySelector('.node-detail-drawer');
                        const tabs = document.querySelectorAll('.node-detail-drawer .el-tabs__item');
                        const r = el ? el.getBoundingClientRect() : null;
                        return { width: r && Math.round(r.width), tabs: [...tabs].map(t => t.textContent.trim()) };
                    }""")
                    results['nodes_drawer'] = dw
                    results['nodes_table'] = page.evaluate('''() => {
                        const w = document.querySelector('.el-table__body-wrapper');
                        const op = document.querySelector('.el-table__fixed-right .cell, .el-table__body tr td:last-child');
                        return w ? {scrollWidth: w.scrollWidth, clientWidth: w.clientWidth} : null;
                    }''')
                    # 预检页签
                    page.click('.node-detail-drawer .el-tabs__item:has-text("预检")')
                    page.wait_for_timeout(1600)
                    page.screenshot(path=os.path.join(OUT, f'ui-nodes-preflight-{tag}.png'), full_page=False)
                except Exception as e:
                    logs.append(f'node drawer failed: {e}')
        results['console'] = logs
        browser.close()
    return results


if __name__ == '__main__':
    out = {'1440x900': run(1440, 900, '1440x900'), '390x844': run(390, 844, '390x844')}
    print(json.dumps(out, ensure_ascii=False, indent=1))
