// job history, the list is kept by the server

let historyTimer = null;
const UNFINISHED = ['SUBMITTED', 'RUNNING'];

async function loadHistory() {
    clearTimeout(historyTimer);
    try {
        const [jobsResponse, filesResponse] = await Promise.all([
            fetch(`${API_URL}/jobs/history?limit=20`),
            fetch(`${API_URL}/files/`)
        ]);
        if (!jobsResponse.ok || !filesResponse.ok) throw new Error('request failed');

        const { jobs } = await jobsResponse.json();
        const files = await filesResponse.json();
        const names = Object.fromEntries(files.map(f => [f.filename, f.original_name]));
        el('historyMsg').textContent = '';
        showHistory(jobs, names);

        // keep refreshing while something is still running
        if (jobs.some(job => UNFINISHED.includes(job.status))) historyTimer = setTimeout(loadHistory, 3000);
    } catch (e) {
        console.error('Error loading history:', e);
        el('historyMsg').textContent = 'Could not load the job history.';
    }
}

// a job that has not started or finished yet has no time
function formatTime(value) {
    return value ? new Date(value).toLocaleString() : '-';
}

function showHistory(jobs, names) {
    const area = el('historyArea');
    area.innerHTML = '';
    if (!jobs.length) {
        area.textContent = 'No jobs yet.';
        return;
    }

    const table = document.createElement('table');
    const header = table.insertRow();
    ['Submitted', 'Started', 'Finished', 'Job', 'File', 'Workers', 'Status', 'Seconds', 'Details'].forEach(text => {
        const th = document.createElement('th');
        th.textContent = text;
        header.appendChild(th);
    });

    jobs.forEach(job => {
        const row = table.insertRow();
        const values = [
            formatTime(job.created_at),
            formatTime(job.started_at),
            formatTime(job.finished_at),
            job.job_type === 'ml' ? job.params.algorithm : job.job_type,
            names[job.filename] || job.filename,
            job.params.num_workers ?? '-'
        ];
        values.forEach(v => row.insertCell().textContent = v);

        const badge = document.createElement('span');
        badge.className = `status status-${job.status.toLowerCase()}`;
        badge.textContent = job.status;
        row.insertCell().appendChild(badge);

        row.insertCell().textContent = job.duration_seconds == null ? '-' : job.duration_seconds.toFixed(1);

        const details = row.insertCell();
        if (job.status === 'COMPLETED') {
            const button = document.createElement('button');
            button.className = 'btn btn-secondary';
            button.textContent = 'Results';
            button.onclick = async () => {
                await showResults(job.job_id);
                el('resultsArea').scrollIntoView({ behavior: 'smooth' });
            };
            details.appendChild(button);
        } else {
            // the server only sends a safe message
            details.textContent = job.error || '-';
        }
    });
    area.appendChild(table);
}

window.addEventListener('load', loadHistory);
