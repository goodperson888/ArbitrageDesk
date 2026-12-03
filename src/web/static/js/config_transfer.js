(function () {
    'use strict';
    const MAX_BYTES = 16 * 1024 * 1024;
    const PREF_KEYS = ['arbdesk.crossVenuePrefs', 'desk.detailChart.lines.v1'];
    const $ = id => document.getElementById(id);
    let draft = null, busy = false, restored = false;

    function prefs() {
        const result = {};
        for (const key of PREF_KEYS) {
            try {
                const value = JSON.parse(localStorage.getItem(key) || 'null');
                if (value && typeof value === 'object' && !Array.isArray(value)) result[key] = value;
            } catch (_) { /* Storage can be disabled. Server configuration is still backed up. */ }
        }
        return result;
    }
    function invalidate() {
        draft = null;
        $('config-import-preview').hidden = true;
        $('config-import-button').disabled = true;
    }
    function setBusy(value) {
        busy = value;
        $('config-transfer-settings').setAttribute('aria-busy', String(value));
        for (const id of ['config-export-button', 'config-preview-button', 'config-import-button']) {
            $(id).disabled = value || (id === 'config-import-button' && !draft) ||
                (restored && id !== 'config-export-button');
        }
    }
    async function post(action, payload, binary = false) {
        const response = await fetch('/api/config-transfer/' + action, {
            method: 'POST', credentials: 'same-origin', cache: 'no-store',
            headers: {'Content-Type': 'application/json',
                'X-Local-Token': document.querySelector('meta[name="local-token"]').content},
            body: JSON.stringify(payload)
        });
        if (!response.ok) {
            const failure = await response.json().catch(() => ({}));
            throw new Error(failure.error || '操作失败，请检查服务后重试');
        }
        return binary ? response : response.json();
    }
    function message(id, text) { $(id).textContent = text; }
    function errorText(error) {
        return error instanceof TypeError ? '连接中断，请检查本机服务；导入操作请先核对结果再重试。' : error.message;
    }
    async function exportBackup(event) {
        event.preventDefault();
        if (busy) return;
        const password = $('config-export-password').value;
        const confirm = $('config-export-confirm').value;
        if (password.length < 12 || password.length > 256) {
            message('config-export-result', '备份密码须为 12–256 个字符'); return;
        }
        if (password !== confirm) {
            message('config-export-result', '两次备份密码不一致'); return;
        }
        setBusy(true);
        message('config-export-result', '正在加密备份…');
        try {
            const response = await post('export', {password, password_confirm: confirm, preferences: prefs(),
                include_positions: $('config-export-scope').value !== 'config'}, true);
            const url = URL.createObjectURL(await response.blob());
            const link = document.createElement('a');
            link.href = url;
            link.download = (response.headers.get('Content-Disposition') || '').match(/filename="([A-Za-z0-9.-]+)"/)?.[1] || 'ArbitrageDesk-config.arbbackup';
            document.body.appendChild(link);
            link.click(); link.remove();
            setTimeout(() => URL.revokeObjectURL(url), 1000);
            $('config-export-password').value = '';
            $('config-export-confirm').value = '';
            message('config-export-result', '加密备份已生成，请确认下载已保存，并妥善保管密码。');
        } catch (error) { message('config-export-result', errorText(error)); }
        finally { setBusy(false); }
    }
    async function previewBackup(event) {
        event.preventDefault();
        if (busy || restored) return;
        invalidate();
        const file = $('config-import-file').files?.[0];
        const password = $('config-import-password').value;
        if (!file || file.size > MAX_BYTES || !file.size) {
            message('config-import-result', '请选择不超过 16 MiB 的加密备份文件'); return;
        }
        if (password.length < 12 || password.length > 256) {
            message('config-import-result', '请输入 12–256 个字符的备份密码'); return;
        }
        setBusy(true);
        message('config-import-result', '正在解密检查，不会修改配置…');
        try {
            const bytes = new Uint8Array(await file.arrayBuffer());
            let binary = '';
            for (let offset = 0; offset < bytes.length; offset += 32768) {
                binary += String.fromCharCode(...bytes.subarray(offset, offset + 32768));
            }
            const backup = btoa(binary);
            const result = await post('preview', {backup, password});
            // Editing either input while decrypting invalidates the returned preview.
            if ($('config-import-file').files?.[0] !== file || $('config-import-password').value !== password) {
                message('config-import-result', '文件或密码已改变，请重新预览。'); return;
            }
            draft = {backup, password, backup_id: result.backup_id};
            const summary = result.summary;
            const platforms = summary.credential_platforms.join('、') || '无已保存密钥';
            message('config-import-summary', '备份时间：' + new Date(summary.created_at).toLocaleString() +
                '；内容：' + summary.sections.join('、') + '；密钥平台：' + platforms + '。' +
                (summary.open_positions !== undefined ? ' 未平仓 ' + summary.open_positions + ' 组（需实时核对），已平仓 ' + summary.closed_positions + ' 组（直接恢复）。' : '') +
                (summary.time_note ? ' ' + summary.time_note : ''));
            $('config-import-preview').hidden = false;
            message('config-import-result', '预览完成，尚未导入。确认内容后再覆盖。');
        } catch (error) { message('config-import-result', errorText(error)); }
        finally { setBusy(false); }
    }
    async function importBackup() {
        if (busy || !draft || restored) return;
        const approved = draft;
        setBusy(true);
        message('config-import-result', '正在恢复配置，请等待结果…');
        try {
            const result = await post('import', approved);
            restored = true;
            let prefsSaved = true;
            for (const key of PREF_KEYS) {
                try {
                    if (Object.hasOwn(result.preferences || {}, key)) localStorage.setItem(key, JSON.stringify(result.preferences[key]));
                    else localStorage.removeItem(key);
                } catch (_) { prefsSaved = false; }
            }
            invalidate();
            $('config-import-password').value = '';
            $('config-import-file').value = '';
            message('config-import-result', result.message + (prefsSaved ? '' : ' 浏览器阻止了页面偏好恢复，策略和密钥已保存。'));
        } catch (error) { message('config-import-result', errorText(error)); }
        finally { setBusy(false); }
    }
    document.addEventListener('DOMContentLoaded', () => {
        $('config-export-form').addEventListener('submit', exportBackup);
        $('config-import-form').addEventListener('submit', previewBackup);
        $('config-import-button').addEventListener('click', importBackup);
        $('config-import-file').addEventListener('change', invalidate);
        $('config-import-password').addEventListener('input', invalidate);
        $('settings-dialog').addEventListener('close', () => {
            invalidate();
            for (const id of ['config-export-password', 'config-export-confirm', 'config-import-password']) $(id).value = '';
        });
    });
})();
