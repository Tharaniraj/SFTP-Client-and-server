# Nexus Portable Manager (SFTP / FTP Client and Server)

A lightweight, native Windows application written in Python that functions as both an SFTP and FTP client and server. Designed with a modern dark-mode GUI, it facilitates easy file management and transfers across different protocols.

## Features

- **Multi-Protocol Support**: Seamlessly switch between SFTP and FTP protocols.
- **Dual Functionality**: Contains both Client Workstation and Server Hosting modules in a single application.
- **Client Features**:
  - Connect to remote SFTP and FTP servers.
  - Support for concurrent uploading and downloading of files.
  - Session manager to quickly save and restore connection details.
  - Real-time transfer monitoring (progress bars, speed, and ETA) within an interactive transfer queue.
  - Ability to pause, resume, and cancel active transfers.
- **Server Features**:
  - Host a local SFTP or FTP server.
  - Select any local directory to serve as the root.
  - Built-in real-time server logging console.
- **Modern UI**: Sleek, fully-responsive dark-mode user interface powered by PySide6.

## Requirements

The application runs on Python 3.x and requires the following third-party libraries:
- `PySide6`
- `paramiko`
- `pyftpdlib`

Install the required dependencies via `pip`:
```bash
pip install PySide6 paramiko pyftpdlib
```

## Running the Application

To start the Nexus Portable Manager, simply execute the main script:

```bash
python app.py
```

## Building a Portable Executable

To compile the application into a standalone portable `.exe` file without the need to install Python or modules on target machines, you can use PyInstaller (as indicated by the `app.spec` file in the repository):

```bash
pip install pyinstaller
pyinstaller app.spec
```

The resulting executable will be placed in the `dist` directory.
