// job settings and results

let fileColumns = [];
let jobTimer = null;

const NUMERIC_TYPES = ['int', 'bigint', 'smallint', 'tinyint', 'long', 'float', 'double', 'decimal'];
const isNumeric = column => NUMERIC_TYPES.some(t => column.type.startsWith(t));
const el = id => document.getElementById(id);

// called after inspect or clean, the lists come from the file itself
function setColumns(columns) {
    fileColumns = columns || [];
    updateJobForm();
}

function fillSelect(id, columns) {
    const select = el(id);
    const old = select.value;
    select.innerHTML = '';
    select.add(new Option('Select a column...', ''));
    columns.forEach(c => select.add(new Option(`${c.name} (${c.type})`, c.name)));
    if (columns.some(c => c.name === old)) select.value = old;
}

function checkedFeatures() {
    return [...document.querySelectorAll('#featureList input:checked')].map(box => box.value);
}

function fillFeatures(columns) {
    const checked = checkedFeatures();
    const list = el('featureList');
    list.innerHTML = '';
    columns.forEach(c => {
        const label = document.createElement('label');
        const box = document.createElement('input');
        box.type = 'checkbox';
        box.value = c.name;
        box.checked = checked.includes(c.name);
        label.append(box, ` ${c.name}`);
        list.appendChild(label);
    });
    if (!columns.length) list.textContent = 'No numeric columns.';
}

// show only the fields that the chosen job needs
function updateJobForm() {
    const isMl = el('jobType').value === 'ml';
    const algo = el('mlAlgo').value;
    const supervised = algo === 'linear_regression' || algo === 'logistic_regression';
    const listInput = el('itemsShape').value === 'list';

    el('ml-options').hidden = !isMl;
    el('columnsHint').hidden = fileColumns.length > 0;
    el('supervisedFields').hidden = !supervised;
    el('featureFields').hidden = algo === 'fpgrowth';
    el('kmeansFields').hidden = algo !== 'kmeans';
    el('fpgrowthFields').hidden = algo !== 'fpgrowth';
    el('pairFields').hidden = listInput;
    el('listFields').hidden = !listInput;
    el('jobMsg').textContent = '';

    const numeric = fileColumns.filter(isNumeric);
    fillSelect('targetCol', algo === 'linear_regression' ? numeric : fileColumns);
    fillFeatures(numeric.filter(c => !supervised || c.name !== el('targetCol').value));
    ['transactionCol', 'itemCol', 'itemsCol'].forEach(id => fillSelect(id, fileColumns));
}

// returns {params} or {error}
function readJobParams() {
    const params = { num_workers: Number(el('numWorkers').value) };
    if (el('jobType').value !== 'ml') return { params };

    if (!fileColumns.length) return { error: 'Load the columns first.' };
    const algo = el('mlAlgo').value;
    params.algorithm = algo;

    if (algo === 'fpgrowth') {
        if (el('itemsShape').value === 'list') {
            params.items_col = el('itemsCol').value;
            if (!params.items_col) return { error: 'Choose the items column.' };
        } else {
            params.transaction_col = el('transactionCol').value;
            params.item_col = el('itemCol').value;
            if (!params.transaction_col || !params.item_col) return { error: 'Choose the transaction and item columns.' };
            if (params.transaction_col === params.item_col) return { error: 'The two columns must be different.' };
        }
        for (const [key, id] of [['min_support', 'minSupport'], ['min_confidence', 'minConfidence']]) {
            params[key] = Number(el(id).value);
            if (!(params[key] > 0 && params[key] <= 1)) return { error: `${key} must be more than 0 and at most 1.` };
        }
        return { params };
    }

    params.feature_cols = checkedFeatures();
    if (!params.feature_cols.length) return { error: 'Choose at least one feature column.' };

    if (algo === 'kmeans') {
        params.k = Number(el('kValue').value);
        if (!Number.isInteger(params.k) || params.k < 2) return { error: 'k must be a whole number, 2 or more.' };
        return { params };
    }

    params.target_col = el('targetCol').value;
    if (!params.target_col) return { error: 'Choose the target column.' };
    if (algo === 'logistic_regression') {
        const target = fileColumns.find(c => c.name === params.target_col);
        // distinct counts the empty value as well
        const classes = target.distinct - (target.missing ? 1 : 0);
        if (classes < 2) return { error: `The target needs at least 2 values, this column has ${classes}.` };
    }
    params.test_size = Number(el('testSize').value);
    if (!(params.test_size > 0 && params.test_size < 1)) return { error: 'Test size must be between 0 and 1.' };
    return { params };
}

function showJobError(text) {
    el('jobMsg').textContent = text;
}

async function submitJob() {
    const filename = el('fileSelect').value;
    if (!filename) return showJobError('Please select a file first.');

    const { params, error } = readJobParams();
    if (error) return showJobError(error);
    showJobError('');

    try {
        const response = await fetch(`${API_URL}/jobs/submit`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ filename, job_type: el('jobType').value, params })
        });
        const result = await response.json();
        if (!response.ok) {
            const detail = result.detail;
            return showJobError(typeof detail === 'string' ? detail : detail?.error || 'Submission failed.');
        }
        monitorJob(result.job_id);
        loadHistory();
    } catch (e) {
        console.error('Error submitting job:', e);
        showJobError('Could not reach the server.');
    }
}

function monitorJob(jobId) {
    const log = el('status-log');
    log.textContent = `Job ${jobId} submitted. Waiting for results...\n`;
    el('resultsArea').innerHTML = '';
    clearInterval(jobTimer);

    jobTimer = setInterval(async () => {
        try {
            const response = await fetch(`${API_URL}/jobs/${jobId}`);
            if (!response.ok) throw new Error('job not found');
            const { status, error } = await response.json();
            log.textContent += `Status: ${status}\n`;
            if (status === 'COMPLETED') {
                clearInterval(jobTimer);
                showResults(jobId);
            } else if (!UNFINISHED.includes(status)) {
                // FAILED, INTERRUPTED or CANCELLED, never shown as a result
                clearInterval(jobTimer);
                log.textContent += error || `Job ${status}.`;
            }
        } catch (e) {
            clearInterval(jobTimer);
            log.textContent += 'Lost the connection to the server.';
        }
    }, 2000);
}

async function showResults(jobId) {
    try {
        const response = await fetch(`${API_URL}/jobs/${jobId}/results`);
        const result = await response.json();
        renderResults(el('resultsArea'), result, jobId);
    } catch (e) {
        console.error('Error fetching results:', e);
        el('resultsArea').textContent = 'Could not load the results.';
    }
}

function formatValue(value) {
    if (Array.isArray(value)) return value.map(formatValue).join(', ');
    if (typeof value === 'number' && !Number.isInteger(value)) return Number(value.toFixed(4));
    return value;
}

function addTable(area, title, headers, rows) {
    if (!rows.length) return;
    const heading = document.createElement('h3');
    heading.textContent = title;
    area.append(heading, buildTable(headers, rows.map(row => row.map(formatValue))));
}

// list of objects with the same keys
function addObjects(area, title, list) {
    if (!list || !list.length) return;
    const keys = Object.keys(list[0]);
    addTable(area, title, keys, list.map(item => keys.map(k => item[k])));
}

function addDownload(area, result, jobId) {
    const link = document.createElement('a');
    link.className = 'btn btn-secondary';
    link.textContent = 'Download results (JSON)';
    link.href = URL.createObjectURL(new Blob([JSON.stringify(result, null, 2)], { type: 'application/json' }));
    link.download = `${jobId}_results.json`;
    area.appendChild(link);
}

function renderResults(area, result, jobId) {
    area.innerHTML = '';
    if (result.error || result.detail) {
        const p = document.createElement('p');
        p.className = 'job-error';
        p.textContent = String(result.error || result.detail).split('\n')[0];
        area.appendChild(p);
        return;
    }

    if (result.rows_before !== undefined) {
        addTable(area, 'Cleaning', ['Rows before', 'Rows after', 'Duplicates removed', 'Missing handled'],
            [[result.rows_before, result.rows_after, result.duplicates_removed, result.missing_handled]]);
    } else if (result.column_details) {
        showStats(area, result);
    } else if (result.metrics) {
        const details = result.details || {};
        const info = document.createElement('p');
        info.textContent = `${result.algorithm}: ${result.rows_used ?? '-'} rows used`;
        area.appendChild(info);
        addTable(area, 'Metrics', ['Metric', 'Value'], Object.entries(result.metrics));
        addTable(area, 'Coefficients', ['Column', 'Coefficient'], Object.entries(details.coefficients || {}));
        // text targets are numbered by the job, show which number is which
        addTable(area, 'Classes', ['Number', 'Class'], (details.label_mapping || []).map((name, i) => [i, name]));
        addObjects(area, 'Predictions sample', details.predictions_sample);
        addObjects(area, 'Clusters', (details.clusters || []).map(c => ({ cluster: c.cluster_id, count: c.count, ...c.center })));
        addObjects(area, 'Frequent itemsets', details.frequent_itemsets);
        addObjects(area, 'Association rules', details.association_rules);
    } else {
        // the current ml_job still returns a flat object
        const pre = document.createElement('pre');
        pre.textContent = JSON.stringify(result, null, 2);
        area.appendChild(pre);
    }
    addDownload(area, result, jobId);
}
