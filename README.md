# Chunked File Drop

A self-contained Python file drop server with **guaranteed chunked streaming**.

## Features

- **Chunked Streaming** - Client sends files in 1MB chunks (not buffered in memory)
- **SHA-256 Checksum Verification** - Integrity guaranteed on every transfer
- **Atomic File Writes** - Uses `.tmp` file during transfer, renames only after verification
- **Progress Tracking** - Real-time chunk acknowledgment and progress display
- **Auto-Venv Bootstrap** - Creates isolated Python environment on first run
- **Cloudflare Tunnel Support** - Optional public URL for remote transfers

## Quick Start

```bash
python3 file_drop_server.py
```

The server will:
1. Auto-create a virtual environment (`.venv_drop/`)
2. Install Flask dependency
3. Start serving on `http://localhost:8765`

## Screenshot

![File Drop UI](screenshot_browser.png)

## How It Works

1. Client initiates upload with filename and size
2. Server creates `.tmp` file and begins receiving chunks
3. Each chunk is acknowledged with progress
4. On completion, SHA-256 checksum is verified
5. File is atomically renamed from `.tmp` to final filename

## Configuration

Edit the constants at the top of `file_drop_server.py`:

- `LOCAL_PORT` - Server port (default: 8765)
- `CHUNK_SIZE` - Upload chunk size (default: 1MB)
- `UPLOAD_DIR` - Where files are saved (default: `uploads/`)

## License

MIT
