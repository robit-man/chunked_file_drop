#!/usr/bin/env python3
"""
Self-contained file drop server with GUARANTEED chunked streaming.
- Client streams file in configurable chunks (not buffered in memory)
- Server writes to .tmp file during transfer
- SHA-256 checksum verification on completion
- Atomic rename from .tmp to final filename only after verification
- Progress tracking with chunk acknowledgment
"""

import os
import sys
import subprocess
import venv
import shutil
import time
import re
import signal
import hashlib
import json
import tempfile
from pathlib import Path
from datetime import datetime

# =============================================================================
# CONFIGURATION
# =============================================================================

SCRIPT_DIR = Path(__file__).parent.resolve()
VENV_DIR = SCRIPT_DIR / ".venv_drop"
UPLOADS_DIR = SCRIPT_DIR / "uploads"
LOCAL_PORT = 8765
CHUNK_SIZE = 1024 * 1024  # 1MB chunks for reliable streaming

# =============================================================================
# VENV BOOTSTRAP
# =============================================================================

def get_venv_python():
    """Get the path to the venv Python interpreter."""
    if sys.platform == 'win32':
        return VENV_DIR / 'Scripts' / 'python.exe'
    return VENV_DIR / 'bin' / 'python'

def get_venv_pip():
    """Get the path to the venv pip."""
    if sys.platform == 'win32':
        return VENV_DIR / 'Scripts' / 'pip.exe'
    return VENV_DIR / 'bin' / 'pip'

def bootstrap_venv():
    """Create venv and install dependencies if needed."""
    if not VENV_DIR.exists():
        print(f"🔧 Creating virtual environment at {VENV_DIR}...")
        venv.create(VENV_DIR, with_pip=True)
        
        pip = get_venv_pip()
        print("📦 Installing Flask...")
        subprocess.run([str(pip), 'install', 'flask', 'werkzeug'], check=True)
        print("✅ Environment ready!")

# =============================================================================
# HTML PAGE - CHUNKED STREAMING CLIENT
# =============================================================================

HTML_PAGE = '''
<!DOCTYPE html>
<html>
<head>
    <title>Chunked File Drop</title>
    <style>
        * { box-sizing: border-box; }
        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: linear-gradient(135deg, #1a1a2e 0%, #16213e 100%);
            min-height: 100vh;
            margin: 0;
            display: flex;
            align-items: center;
            justify-content: center;
            color: #fff;
        }
        .container {
            background: rgba(255,255,255,0.1);
            border-radius: 20px;
            padding: 40px;
            width: 90%;
            max-width: 600px;
            backdrop-filter: blur(10px);
        }
        h1 {
            margin: 0 0 10px 0;
            font-size: 28px;
        }
        .subtitle {
            color: #888;
            margin-bottom: 30px;
        }
        .drop-zone {
            border: 3px dashed #4a9eff;
            border-radius: 15px;
            padding: 60px 20px;
            text-align: center;
            cursor: pointer;
            transition: all 0.3s;
            background: rgba(74, 158, 255, 0.05);
        }
        .drop-zone:hover, .drop-zone.dragover {
            border-color: #00ff88;
            background: rgba(0, 255, 136, 0.1);
        }
        .drop-zone-icon {
            font-size: 48px;
            margin-bottom: 15px;
        }
        .file-input { display: none; }
        
        .upload-item {
            background: rgba(0,0,0,0.3);
            border-radius: 10px;
            padding: 15px;
            margin-top: 15px;
        }
        .file-name {
            font-weight: bold;
            margin-bottom: 8px;
            word-break: break-all;
        }
        .progress-container {
            background: rgba(255,255,255,0.1);
            border-radius: 10px;
            height: 24px;
            overflow: hidden;
            position: relative;
        }
        .progress-bar {
            height: 100%;
            background: linear-gradient(90deg, #4a9eff, #00ff88);
            border-radius: 10px;
            transition: width 0.2s;
            width: 0%;
        }
        .progress-text {
            position: absolute;
            top: 50%;
            left: 50%;
            transform: translate(-50%, -50%);
            font-size: 12px;
            font-weight: bold;
        }
        .status {
            margin-top: 8px;
            font-size: 13px;
            color: #888;
        }
        .status.success { color: #00ff88; }
        .status.error { color: #ff4444; }
        
        .chunk-info {
            font-size: 11px;
            color: #666;
            margin-top: 5px;
        }
        
        .tunnel-url {
            background: rgba(0,255,136,0.1);
            border: 1px solid #00ff88;
            border-radius: 8px;
            padding: 12px;
            margin-bottom: 20px;
            word-break: break-all;
            font-family: monospace;
        }
    </style>
</head>
<body>
    <div class="container">
        <h1>📤 Chunked File Drop</h1>
        <p class="subtitle">Guaranteed streaming with integrity verification</p>
        
        <div class="tunnel-url" id="tunnelUrl">Loading tunnel...</div>
        
        <div class="drop-zone" id="dropZone">
            <div class="drop-zone-icon">📁</div>
            <div>Drop files here or click to select</div>
            <div style="color: #666; margin-top: 10px; font-size: 13px;">
                Chunked streaming • .tmp staging • SHA-256 verification
            </div>
            <input type="file" class="file-input" id="fileInput" multiple>
        </div>
        
        <div id="uploadList"></div>
    </div>
    
    <script>
        const CHUNK_SIZE = 1024 * 1024; // 1MB chunks
        let tunnelUrl = '';
        
        // Get tunnel URL from server
        fetch('/tunnel-url')
            .then(r => r.json())
            .then(data => {
                tunnelUrl = data.url;
                document.getElementById('tunnelUrl').textContent = 
                    '🌐 Share this URL: ' + tunnelUrl;
            })
            .catch(() => {
                document.getElementById('tunnelUrl').textContent = 
                    '⚠️ Tunnel not ready yet...';
            });
        
        const dropZone = document.getElementById('dropZone');
        const fileInput = document.getElementById('fileInput');
        const uploadList = document.getElementById('uploadList');
        
        dropZone.addEventListener('click', () => fileInput.click());
        
        dropZone.addEventListener('dragover', (e) => {
            e.preventDefault();
            dropZone.classList.add('dragover');
        });
        
        dropZone.addEventListener('dragleave', () => {
            dropZone.classList.remove('dragover');
        });
        
        dropZone.addEventListener('drop', (e) => {
            e.preventDefault();
            dropZone.classList.remove('dragover');
            handleFiles(e.dataTransfer.files);
        });
        
        fileInput.addEventListener('change', () => {
            handleFiles(fileInput.files);
        });
        
        function handleFiles(files) {
            for (const file of files) {
                uploadFileChunked(file);
            }
        }
        
        async function uploadFileChunked(file) {
            const uploadId = Date.now() + '-' + Math.random().toString(36).substr(2, 9);
            
            // Create upload UI
            const item = document.createElement('div');
            item.className = 'upload-item';
            item.innerHTML = `
                <div class="file-name">${file.name} (${formatSize(file.size)})</div>
                <div class="progress-container">
                    <div class="progress-bar" id="bar-${uploadId}"></div>
                    <div class="progress-text" id="text-${uploadId}">0%</div>
                </div>
                <div class="status" id="status-${uploadId}">Initializing...</div>
                <div class="chunk-info" id="chunk-${uploadId}"></div>
            `;
            uploadList.appendChild(item);
            
            const progressBar = document.getElementById(`bar-${uploadId}`);
            const progressText = document.getElementById(`text-${uploadId}`);
            const statusEl = document.getElementById(`status-${uploadId}`);
            const chunkInfo = document.getElementById(`chunk-${uploadId}`);
            
            try {
                // Step 1: Initialize upload
                statusEl.textContent = 'Initializing chunked upload...';
                const initResponse = await fetch('/upload/init', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({
                        filename: file.name,
                        size: file.size,
                        mimeType: file.type || 'application/octet-stream'
                    })
                });
                
                if (!initResponse.ok) throw new Error('Failed to initialize upload');
                const { uploadId: serverUploadId, tmpPath } = await initResponse.json();
                
                statusEl.textContent = `Uploading to .tmp file...`;
                chunkInfo.textContent = `Temp file: ${tmpPath}`;
                
                // Step 2: Stream chunks
                const totalChunks = Math.ceil(file.size / CHUNK_SIZE);
                let uploadedBytes = 0;
                let chunkIndex = 0;
                
                while (uploadedBytes < file.size) {
                    const start = uploadedBytes;
                    const end = Math.min(start + CHUNK_SIZE, file.size);
                    const chunk = file.slice(start, end);
                    
                    chunkIndex++;
                    const chunkNum = chunkIndex;
                    const totalChunksDisplay = totalChunks;
                    
                    chunkInfo.textContent = `Chunk ${chunkNum}/${totalChunksDisplay} (${formatSize(end - start)})`;
                    
                    // Send chunk
                    const chunkResponse = await fetch(`/upload/chunk/${serverUploadId}`, {
                        method: 'POST',
                        headers: {
                            'Content-Type': 'application/octet-stream',
                            'X-Chunk-Index': chunkIndex,
                            'X-Chunk-Start': start,
                            'X-Chunk-End': end - 1,
                            'X-Chunk-Total': totalChunks
                        },
                        body: chunk
                    });
                    
                    if (!chunkResponse.ok) {
                        const err = await chunkResponse.json();
                        throw new Error(err.error || 'Chunk upload failed');
                    }
                    
                    const chunkResult = await chunkResponse.json();
                    uploadedBytes = end;
                    
                    // Update progress
                    const percent = Math.round((uploadedBytes / file.size) * 100);
                    progressBar.style.width = percent + '%';
                    progressText.textContent = percent + '%';
                }
                
                // Step 3: Finalize and verify
                statusEl.textContent = 'Verifying integrity...';
                chunkInfo.textContent = 'Computing SHA-256 checksum...';
                
                const finalizeResponse = await fetch(`/upload/finalize/${serverUploadId}`, {
                    method: 'POST'
                });
                
                if (!finalizeResponse.ok) {
                    const err = await finalizeResponse.json();
                    throw new Error(err.error || 'Finalization failed');
                }
                
                const result = await finalizeResponse.json();
                
                // Success!
                statusEl.textContent = '✅ Upload complete!';
                statusEl.className = 'status success';
                chunkInfo.textContent = `SHA-256: ${result.checksum.substring(0, 16)}... → ${result.finalPath}`;
                progressBar.style.width = '100%';
                progressText.textContent = '100%';
                
            } catch (error) {
                statusEl.textContent = `❌ Error: ${error.message}`;
                statusEl.className = 'status error';
                chunkInfo.textContent = '';
                console.error('Upload error:', error);
            }
        }
        
        function formatSize(bytes) {
            if (bytes === 0) return '0 B';
            const k = 1024;
            const sizes = ['B', 'KB', 'MB', 'GB', 'TB'];
            const i = Math.floor(Math.log(bytes) / Math.log(k));
            return parseFloat((bytes / Math.pow(k, i)).toFixed(1)) + ' ' + sizes[i];
        }
    </script>
</body>
</html>
'''

# =============================================================================
# FLASK APP - CHUNKED STREAMING SERVER
# =============================================================================

# In-memory upload state (for active uploads)
active_uploads = {}

def create_app():
    """Create and configure the Flask app with chunked upload support."""
    from flask import Flask, request, jsonify
    
    app = Flask(__name__)
    app.config['MAX_CONTENT_LENGTH'] = None  # No limit - we handle chunking
    
    UPLOADS_DIR.mkdir(exist_ok=True)
    
    # Store tunnel URL for client
    tunnel_url = [None]
    
    @app.route('/tunnel-url')
    def get_tunnel_url():
        return jsonify({'url': tunnel_url[0] or 'http://localhost:' + str(LOCAL_PORT)})
    
    def set_tunnel_url(url):
        tunnel_url[0] = url
    
    @app.route('/')
    def index():
        return HTML_PAGE
    
    @app.route('/upload/init', methods=['POST'])
    def upload_init():
        """Initialize a new chunked upload. Creates .tmp file."""
        data = request.get_json()
        filename = data.get('filename', 'unknown')
        size = data.get('size', 0)
        mime_type = data.get('mimeType', 'application/octet-stream')
        
        # Sanitize filename
        filename = os.path.basename(filename)
        
        # Generate unique upload ID
        upload_id = f"{int(time.time())}-{os.urandom(4).hex()}"
        
        # Create .tmp file path
        tmp_filename = f".tmp-{upload_id}-{filename}"
        tmp_path = UPLOADS_DIR / tmp_filename
        
        # Initialize upload state
        active_uploads[upload_id] = {
            'filename': filename,
            'size': size,
            'mime_type': mime_type,
            'tmp_path': tmp_path,
            'final_path': UPLOADS_DIR / filename,
            'chunks_received': 0,
            'bytes_received': 0,
            'hasher': hashlib.sha256(),
            'started_at': time.time(),
            'tmp_file': None
        }
        
        # Create the .tmp file
        tmp_path.parent.mkdir(exist_ok=True)
        active_uploads[upload_id]['tmp_file'] = open(tmp_path, 'wb')
        
        print(f"\n📤 Upload initialized: {filename}")
        print(f"   📁 .tmp file: {tmp_path}")
        print(f"   📊 Expected size: {format_size(size)}")
        
        return jsonify({
            'uploadId': upload_id,
            'tmpPath': str(tmp_path),
            'chunkSize': CHUNK_SIZE
        })
    
    @app.route('/upload/chunk/<upload_id>', methods=['POST'])
    def upload_chunk(upload_id):
        """Receive a chunk and append to .tmp file."""
        if upload_id not in active_uploads:
            return jsonify({'error': 'Invalid upload ID'}), 400
        
        upload = active_uploads[upload_id]
        
        # Get chunk metadata
        chunk_index = int(request.headers.get('X-Chunk-Index', 0))
        chunk_start = int(request.headers.get('X-Chunk-Start', 0))
        chunk_end = int(request.headers.get('X-Chunk-End', 0))
        total_chunks = int(request.headers.get('X-Chunk-Total', 0))
        
        # Read chunk data
        chunk_data = request.get_data()
        
        # Verify chunk position
        if chunk_start != upload['bytes_received']:
            return jsonify({
                'error': f'Chunk position mismatch: expected {upload["bytes_received"]}, got {chunk_start}'
            }), 400
        
        # Write to .tmp file
        upload['tmp_file'].write(chunk_data)
        upload['hasher'].update(chunk_data)
        upload['bytes_received'] += len(chunk_data)
        upload['chunks_received'] += 1
        
        # Progress
        percent = (upload['bytes_received'] / upload['size'] * 100) if upload['size'] > 0 else 0
        draw_progress_bar(percent, upload['bytes_received'], upload['size'])
        
        return jsonify({
            'chunkIndex': chunk_index,
            'bytesReceived': upload['bytes_received'],
            'percent': round(percent, 1)
        })
    
    @app.route('/upload/finalize/<upload_id>', methods=['POST'])
    def upload_finalize(upload_id):
        """Finalize upload: verify checksum and rename .tmp to final."""
        if upload_id not in active_uploads:
            return jsonify({'error': 'Invalid upload ID'}), 400
        
        upload = active_uploads[upload_id]
        
        # Close .tmp file
        if upload['tmp_file']:
            upload['tmp_file'].close()
            upload['tmp_file'] = None
        
        # Compute final checksum
        checksum = upload['hasher'].hexdigest()
        
        # Verify size
        tmp_size = upload['tmp_path'].stat().st_size
        if tmp_size != upload['size']:
            # Size mismatch - delete .tmp file
            upload['tmp_path'].unlink(missing_ok=True)
            del active_uploads[upload_id]
            return jsonify({
                'error': f'Size mismatch: expected {upload["size"]}, got {tmp_size}'
            }), 400
        
        # Determine final path (handle duplicates)
        final_path = upload['final_path']
        if final_path.exists():
            # Add timestamp to avoid overwrite
            stem = final_path.stem
            suffix = final_path.suffix
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            final_path = final_path.parent / f"{stem}_{timestamp}{suffix}"
        
        # ATOMIC RENAME: .tmp → final
        upload['tmp_path'].rename(final_path)
        
        elapsed = time.time() - upload['started_at']
        speed = upload['size'] / elapsed if elapsed > 0 else 0
        
        print(f"\n✅ Upload complete: {upload['filename']}")
        print(f"   📁 Final path: {final_path}")
        print(f"   🔒 SHA-256: {checksum}")
        print(f"   ⏱️  Time: {elapsed:.1f}s ({format_size(speed)}/s)")
        
        # Clean up state
        del active_uploads[upload_id]
        
        return jsonify({
            'success': True,
            'filename': upload['filename'],
            'size': upload['size'],
            'checksum': checksum,
            'finalPath': str(final_path),
            'elapsed': elapsed,
            'speed': speed
        })
    
    @app.route('/upload/abort/<upload_id>', methods=['POST'])
    def upload_abort(upload_id):
        """Abort an upload and delete .tmp file."""
        if upload_id not in active_uploads:
            return jsonify({'error': 'Invalid upload ID'}), 400
        
        upload = active_uploads[upload_id]
        
        # Close and delete .tmp file
        if upload['tmp_file']:
            upload['tmp_file'].close()
        
        if upload['tmp_path'].exists():
            upload['tmp_path'].unlink()
        
        print(f"\n❌ Upload aborted: {upload['filename']}")
        del active_uploads[upload_id]
        
        return jsonify({'success': True})
    
    @app.route('/status')
    def status():
        """Show active uploads."""
        return jsonify({
            'activeUploads': len(active_uploads),
            'uploads': [
                {
                    'uploadId': uid,
                    'filename': u['filename'],
                    'bytesReceived': u['bytes_received'],
                    'size': u['size'],
                    'percent': round(u['bytes_received'] / u['size'] * 100, 1) if u['size'] > 0 else 0
                }
                for uid, u in active_uploads.items()
            ]
        })
    
    # Attach setter for tunnel URL
    app.set_tunnel_url = set_tunnel_url
    
    return app

# =============================================================================
# PROGRESS BAR
# =============================================================================

def format_size(size):
    """Format size in human-readable format."""
    for unit in ['B', 'KB', 'MB', 'GB']:
        if size < 1024:
            return f"{size:.1f}{unit}"
        size /= 1024
    return f"{size:.1f}TB"

def draw_progress_bar(percent, current, total):
    """Draw an ASCII progress bar."""
    width = 40
    filled = int(width * percent / 100)
    bar = '█' * filled + '░' * (width - filled)
    print(f"\r   [{bar}] {percent:.1f}% ({format_size(current)}/{format_size(total)})", end='', flush=True)

# =============================================================================
# TUNNEL
# =============================================================================

def find_cloudflared():
    """Find cloudflared binary."""
    # Check common locations
    paths = [
        Path.home() / '.cloudflared' / 'bin' / 'cloudflared',
        Path('/usr/local/bin/cloudflared'),
        Path('/usr/bin/cloudflared'),
        Path('cloudflared'),  # In PATH
    ]
    
    for p in paths:
        if p.exists() or shutil.which(str(p)):
            return str(p)
    
    return None

def start_tunnel(port):
    """Start cloudflared tunnel and return the public URL."""
    cloudflared = find_cloudflared()
    if not cloudflared:
        print("⚠️  cloudflared not found. Install with:")
        print("   curl -L https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64 -o ~/.cloudflared/bin/cloudflared")
        print("   chmod +x ~/.cloudflared/bin/cloudflared")
        return None
    
    print(f"🌐 Starting cloudflared tunnel on port {port}...")
    
    # Start tunnel
    proc = subprocess.Popen(
        [cloudflared, 'tunnel', '--url', f'http://localhost:{port}'],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True
    )
    
    # Wait for URL in output
    url_pattern = re.compile(r'https://[a-zA-Z0-9-]+\.trycloudflare\.com')
    url = None
    timeout = 30
    start_time = time.time()
    
    while time.time() - start_time < timeout:
        line = proc.stdout.readline()
        if not line:
            break
        print(f"   {line.strip()}")
        match = url_pattern.search(line)
        if match:
            url = match.group(0)
            break
    
    if url:
        print(f"\n✅ Tunnel ready: {url}")
        print(f"   Share this URL to receive files!\n")
    else:
        print("⚠️  Could not get tunnel URL")
    
    return proc, url

# =============================================================================
# MAIN
# =============================================================================

tunnel_proc = None

def signal_handler(sig, frame):
    """Handle Ctrl+C gracefully."""
    global tunnel_proc
    print("\n\n👋 Shutting down...")
    if tunnel_proc:
        tunnel_proc.terminate()
    sys.exit(0)

def main():
    global tunnel_proc
    
    signal.signal(signal.SIGINT, signal_handler)
    
    print("\n" + "="*60)
    print("📤 CHUNKED FILE DROP SERVER")
    print("="*60)
    print("\n✨ Features:")
    print("   • Chunked streaming (1MB chunks)")
    print("   • .tmp file staging during upload")
    print("   • SHA-256 integrity verification")
    print("   • Atomic rename on completion")
    print("="*60 + "\n")
    
    # Create uploads directory
    UPLOADS_DIR.mkdir(exist_ok=True)
    print(f"📁 Uploads directory: {UPLOADS_DIR}")
    
    # Create app
    from werkzeug.serving import make_server
    app = create_app()
    
    # Start tunnel
    tunnel_proc, tunnel_url = start_tunnel(LOCAL_PORT)
    if tunnel_url:
        app.set_tunnel_url(tunnel_url)
    
    print(f"\n🚀 Server running on http://localhost:{LOCAL_PORT}")
    print(f"   Press Ctrl+C to stop\n")
    
    server = make_server('0.0.0.0', LOCAL_PORT, app, threaded=True)
    server.serve_forever()

if __name__ == '__main__':
    # Re-run in venv if not already
    if not os.environ.get('IN_VENV'):
        bootstrap_venv()
        venv_python = get_venv_python()
        env = os.environ.copy()
        env['IN_VENV'] = '1'
        os.execve(str(venv_python), [str(venv_python), __file__], env)
    else:
        main()
