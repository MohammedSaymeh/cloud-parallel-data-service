// inspect and cleaning section

// each button has its own message line, so it shows up next to it
function showPrepareMsg(text, isError, id = 'prepareMsg') {
    const msg = document.getElementById(id);
    msg.textContent = text;
    msg.className = isError ? 'error' : '';
}

function clearInspect() {
    showPrepareMsg('', false);
    showPrepareMsg('', false, 'cleanMsg');
    document.getElementById('inspectArea').innerHTML = '';
    document.getElementById('cleanArea').innerHTML = '';
    setColumns([]);
}

// textContent only, the values come from the user's file
function buildTable(headers, rows) {
    const table = document.createElement('table');
    const addRow = (values, tag) => {
        const tr = table.insertRow();
        values.forEach(v => {
            const cell = document.createElement(tag);
            cell.textContent = v === null || v === undefined ? '-' : v;
            tr.appendChild(cell);
        });
    };
    addRow(headers, 'th');
    rows.forEach(r => addRow(r, 'td'));

    const wrapper = document.createElement('div');
    wrapper.className = 'table-scroll';
    wrapper.appendChild(table);
    return wrapper;
}

function showStats(area, stats) {
    const summary = document.createElement('p');
    summary.textContent = `${stats.rows} rows, ${stats.num_columns} columns`;
    area.appendChild(summary);

    const columns = stats.column_details || [];
    area.appendChild(buildTable(
        ['Column', 'Type', 'Missing', 'Distinct', 'Min', 'Max', 'Mean'],
        columns.map(c => [c.name, c.type, c.missing, c.distinct, c.min, c.max, c.mean])
    ));

    if (stats.sample && stats.sample.length) {
        const names = columns.map(c => c.name);
        const title = document.createElement('h3');
        title.textContent = 'Sample';
        area.appendChild(title);
        area.appendChild(buildTable(names, stats.sample.map(row => names.map(n => row[n]))));
    }
}

// returns the result, or null after showing the error
async function postPrepare(path, body, msgId) {
    const buttons = [document.getElementById('inspectBtn'), document.getElementById('cleanBtn')];
    buttons.forEach(b => b.disabled = true);
    showPrepareMsg('Running, this can take a minute...', false, msgId);
    try {
        const response = await fetch(`${API_URL}${path}`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(body)
        });
        const result = await response.json();
        if (!response.ok) {
            showPrepareMsg(result.detail || 'Request failed.', true, msgId);
            return null;
        }
        showPrepareMsg('', false, msgId);
        return result;
    } catch (error) {
        console.error(error);
        showPrepareMsg('Could not reach the server.', true, msgId);
        return null;
    } finally {
        buttons.forEach(b => b.disabled = false);
        loadHistory();
    }
}

async function inspectFile() {
    const filename = document.getElementById('fileSelect').value;
    if (!filename) return showPrepareMsg('Please select a file first.', true);

    clearInspect();
    const stats = await postPrepare('/files/inspect', { filename }, 'prepareMsg');
    if (!stats) return;
    showStats(document.getElementById('inspectArea'), stats);
    setColumns(stats.column_details);
}

async function cleanFile() {
    const filename = document.getElementById('fileSelect').value;
    if (!filename) return showPrepareMsg('Please select a file first.', true, 'cleanMsg');

    const area = document.getElementById('cleanArea');
    area.innerHTML = '';
    showPrepareMsg('', false);
    const result = await postPrepare('/files/clean', {
        filename,
        drop_duplicates: document.getElementById('dropDuplicates').checked,
        missing_strategy: document.getElementById('missingStrategy').value
    }, 'cleanMsg');
    if (!result) return;

    area.appendChild(buildTable(
        ['Rows before', 'Rows after', 'Duplicates removed', 'Missing handled'],
        [[result.rows_before, result.rows_after, result.duplicates_removed, result.missing_handled]]
    ));
    showStats(area, result.stats_after);

    // select the cleaned file so the next job uses it
    await loadFiles();
    document.getElementById('fileSelect').value = result.output_file;
    setColumns(result.stats_after.column_details);
}
