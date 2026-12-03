'use strict';
const fs = require('node:fs'), vm = require('node:vm'), assert = require('node:assert/strict');
class Element {
    constructor() { this.listeners = {}; this.value = ''; this.disabled = false; this.hidden = false; this.textContent = ''; this.files = []; }
    addEventListener(name, callback) { this.listeners[name] = callback; }
    setAttribute(name, value) { this[name] = value; }
    click() { downloads++; }
    remove() {}
}
let downloads = 0, nextResponse, requests = [], listeners = {}, urlsRevoked = 0;
const elements = new Map(), storage = new Map();
const $ = id => { if (!elements.has(id)) elements.set(id, new Element()); return elements.get(id); };
const context = vm.createContext({document: {getElementById: $, addEventListener: (name, fn) => { listeners[name] = fn; },
    querySelector: () => ({content: 'fake-local-token'}), createElement: () => new Element(), body: {appendChild() {}}},
    localStorage: {getItem: key => storage.get(key) || null, setItem: (key, value) => storage.set(key, value), removeItem: key => storage.delete(key)},
    fetch: (url, options) => { requests.push({url, options}); return new Promise(resolve => { nextResponse = resolve; }); },
    URL: {createObjectURL: () => 'blob:test', revokeObjectURL: () => { urlsRevoked++; }},
    setTimeout: fn => fn(), Uint8Array, btoa: binary => Buffer.from(binary, 'binary').toString('base64'), console});
vm.runInContext(fs.readFileSync('src/web/static/js/config_transfer.js', 'utf8'), context);
listeners.DOMContentLoaded();
const event = {preventDefault() {}};
const response = data => ({ok: true, json: async () => data});
const tick = () => new Promise(resolve => setImmediate(resolve));
const file = {size: 4, arrayBuffer: async () => Uint8Array.from([1,2,3,4]).buffer};
const previewData = {success: true, backup_id: 'fingerprint', summary: {created_at: '2026-11-21T00:00:00+00:00',
    credential_platforms: ['Arcus'], sections: ['交易策略', '平台密钥']}};
(async () => {
    $('config-export-password').value = 'a-long-backup-password';
    $('config-export-confirm').value = 'different-password';
    await $('config-export-form').listeners.submit(event);
    assert.equal(requests.length, 0, 'mismatched passwords never reach server');
    $('config-export-confirm').value = $('config-export-password').value;
    storage.set('arbdesk.crossVenuePrefs', '{"selectedVenues":["arcus","lighter"]}');
    storage.set('other-app-private-token', 'do-not-export');
    const exporting = $('config-export-form').listeners.submit(event);
    assert.equal($('config-export-button').disabled, true);
    await $('config-export-form').listeners.submit(event);
    assert.equal(requests.length, 1, 'export is singleflight');
    const sent = JSON.parse(requests[0].options.body);
    assert.equal(sent.include_positions, true, 'full migration is the default export scope');
    assert.deepEqual(Object.keys(sent.preferences), ['arbdesk.crossVenuePrefs']);
    assert.equal(requests[0].options.headers['X-Local-Token'], 'fake-local-token');
    nextResponse({ok: true, blob: async () => ({}), headers: {get: () => 'attachment; filename="test.arbbackup"'}});
    await exporting;
    assert.equal(downloads, 1); assert.equal(urlsRevoked, 1);
    assert.equal($('config-export-password').value, '');
    assert.equal($('config-export-confirm').value, '');
    $('config-export-scope').value = 'config';
    $('config-export-password').value = $('config-export-confirm').value = 'a-long-backup-password';
    const configOnly = $('config-export-form').listeners.submit(event);
    assert.equal(JSON.parse(requests.at(-1).options.body).include_positions, false);
    nextResponse({ok: true, blob: async () => ({}), headers: {get: () => null}});
    await configOnly;
    $('config-import-file').files = [file];
    $('config-import-password').value = 'a-long-backup-password';
    const preview = $('config-import-form').listeners.submit(event);
    await tick();
    assert.equal(requests.at(-1).url, '/api/config-transfer/preview');
    nextResponse(response(previewData)); await preview;
    assert.equal($('config-import-preview').hidden, false);
    assert.match($('config-import-summary').textContent, /Arcus/);
    assert.equal($('config-import-button').disabled, false);
    const before = requests.length;
    $('config-import-password').value = 'a-different-password';
    $('config-import-password').listeners.input();
    await $('config-import-button').listeners.click();
    assert.equal(requests.length, before, 'editing password invalidates confirmation');
    let pending = $('config-import-form').listeners.submit(event); await tick();
    $('config-import-file').files = [{...file}];
    $('config-import-file').listeners.change();
    nextResponse(response(previewData)); await pending;
    assert.equal($('config-import-preview').hidden, true, 'stale preview cannot re-enable import');
    pending = $('config-import-form').listeners.submit(event); await tick();
    nextResponse(response(previewData)); await pending;
    pending = $('config-import-button').listeners.click();
    assert.equal(requests.at(-1).url, '/api/config-transfer/import');
    assert.equal(JSON.parse(requests.at(-1).options.body).backup_id, 'fingerprint');
    nextResponse(response({success: true, preferences: {'desk.detailChart.lines.v1': {lower: false}}, message: '请重启项目再核验账户'}));
    await pending;
    assert.equal(storage.get('arbdesk.crossVenuePrefs'), undefined);
    assert.equal(storage.get('other-app-private-token'), 'do-not-export');
    assert.equal(storage.get('desk.detailChart.lines.v1'), '{"lower":false}');
    assert.equal($('config-import-password').value, '');
    assert.equal($('config-import-button').disabled, true);
    assert.match($('config-import-result').textContent, /重启/);
    $('config-export-password').value = 'clear-me-on-close';
    $('settings-dialog').listeners.close();
    assert.equal($('config-export-password').value, '');
    assert.equal(requests.filter(r => r.url.includes('execution')).length, 0, 'migration never starts execution');
    console.log('Configuration migration UI: encrypted download, scoped prefs, preview binding, singleflight and no trading PASS');
})().catch(error => { console.error(error); process.exitCode = 1; });
