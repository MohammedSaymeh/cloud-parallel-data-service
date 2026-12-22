const API_URL = window.location.pathname.startsWith("/ui/") ? window.location.origin : "http://localhost:8000";

function showUploadMsg(text, isError) {
    const msg = document.getElementById('uploadMsg');
    msg.textContent = text;
    msg.className = isError ? 'error' : 'success';
}

async function uploadFile() {
    const file = document.getElementById('fileInput').files[0];
    if (!file) return showUploadMsg("Please select a file first.", true);

    const formData = new FormData();
    formData.append("file", file);

    try {
        const response = await fetch(`${API_URL}/files/upload`, {
            method: 'POST',
            body: formData
        });
        const result = await response.json();
        if (!response.ok) return showUploadMsg(result.detail || "Upload failed.", true);

        showUploadMsg(`${result.filename} uploaded.`, false);
        await loadFiles();
        document.getElementById('fileSelect').value = result.stored_filename;
        clearInspect();
    } catch (error) {
        console.error("Error uploading file:", error);
        showUploadMsg("Could not reach the server.", true);
    }
}

function formatSize(bytes) {
    if (bytes < 1024) return `${bytes} B`;
    if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
    return `${(bytes / 1024 / 1024).toFixed(1)} MB`;
}

async function loadFiles() {
    try {
        const response = await fetch(`${API_URL}/files/`);
        const files = await response.json();
        const select = document.getElementById('fileSelect');
        select.innerHTML = '<option value="">Select a file...</option>';
        files.forEach(f => {
            const option = document.createElement('option');
            option.value = f.filename;
            option.textContent = `${f.original_name} (${formatSize(f.size)})`;
            select.appendChild(option);
        });
    } catch (error) {
        console.error("Error loading files:", error);
    }
}

// Initial load
window.onload = loadFiles;
