"""
Nexus Portable Manager (SFTP/FTP Client and Server)
---------------------------------------------------
This module provides a standalone, portable application featuring both a client and 
a server capable of handling SFTP and FTP protocols. It features a modern PyQt6/PySide6 
graphical user interface.

Key Components:
- SessionManager: Manages the persistence of client connections.
- SFTP/FTP Server & Worker Classes: Implements paramiko and pyftpdlib based servers.
- Client/Transfer Workers: Handlers for threaded file transfers to ensure responsiveness.
- SFTPApp: The main application window bridging the UI and background workers.
"""

import sys
import os
import threading
import stat
import ftplib
import socket
import time
import json
import uuid

from PySide6.QtWidgets import (QApplication, QMainWindow, QWidget, QVBoxLayout,
                               QHBoxLayout, QLabel, QLineEdit, QPushButton, QTabWidget,
                               QListWidget, QMessageBox, QRadioButton,
                               QProgressBar, QTableWidget, QTableWidgetItem, QHeaderView,
                               QComboBox, QFileDialog, QTextEdit)
from PySide6.QtCore import Qt, QThread, Signal

import paramiko
from pyftpdlib.authorizers import DummyAuthorizer
from pyftpdlib.handlers import FTPHandler
from pyftpdlib.servers import FTPServer

CHUNK_SIZE = 16384

# ---------------------------------------------------------------------------
# Session Manager
# ---------------------------------------------------------------------------
class SessionManager:
    """
    Handles the persistence of connection credentials ("sessions") using a local JSON file.
    
    Provides methods to save and load named sessions (including protocol, host, port, 
    username, and password) securely to the disk, avoiding repetitive data entry.
    """
    def __init__(self, filepath="sessions.json"):
        self.filepath = filepath
        self.sessions = self.load()

    def load(self):
        if os.path.exists(self.filepath):
            try:
                with open(self.filepath, "r") as f:
                    return json.load(f)
            except (json.JSONDecodeError, OSError):
                pass
        return {}

    def save(self, name, data):
        self.sessions[name] = data
        try:
            with open(self.filepath, "w") as f:
                json.dump(self.sessions, f, indent=2)
        except OSError as e:
            raise RuntimeError(f"Could not save session: {e}")


# ---------------------------------------------------------------------------
# SFTP server implementation (Paramiko-based)
# ---------------------------------------------------------------------------
class SFTPHandle(paramiko.SFTPHandle):
    """
    Represents a file handle returned by SFTPServerInterface.open() for the SFTP server.
    
    This class maps SFTP read/write operations (offset-based) to standard Python file 
    objects acting on the local filesystem.
    """

    def __init__(self, path, flags):
        super().__init__(flags)
        if (flags & os.O_WRONLY) and (flags & os.O_APPEND):
            mode = "ab"
        elif flags & os.O_WRONLY:
            mode = "wb"
        elif flags & os.O_RDWR:
            mode = "w+b" if (flags & os.O_CREAT) else "r+b"
        else:
            mode = "rb"
        self._file = open(path, mode)
        self.readfile = self._file
        self.writefile = self._file

    def close(self):
        self._file.close()

    def read(self, offset, length):
        try:
            self._file.seek(offset)
            return self._file.read(length)
        except IOError as e:
            return paramiko.SFTPServer.convert_errno(e.errno)

    def write(self, offset, data):
        try:
            self._file.seek(offset)
            self._file.write(data)
            return paramiko.SFTP_OK
        except IOError as e:
            return paramiko.SFTPServer.convert_errno(e.errno)

    def stat(self):
        try:
            return paramiko.SFTPAttributes.from_stat(os.fstat(self._file.fileno()))
        except IOError as e:
            return paramiko.SFTPServer.convert_errno(e.errno)

    def chattr(self, attr):
        return paramiko.SFTP_OK


class SFTPServerInterface(paramiko.SFTPServerInterface):
    """
    A foundational Paramiko SFTP Server interface implementation.
    
    Handles incoming SFTP requests (e.g., list_folder, stat, open, remove) and processes 
    them against the local file system. It restricts operations within the defined `ROOT` 
    directory to prevent unauthorized directory traversal.
    """
    ROOT = "."

    def _realpath(self, path):
        root = os.path.abspath(self.ROOT)
        if not path.startswith("/"):
            path = "/" + path
        path = os.path.normpath(path)
        full = os.path.abspath(root + path)
        # Prevent directory traversal
        if not full.startswith(root):
            full = root
        return full

    def list_folder(self, path):
        real = self._realpath(path)
        try:
            out = []
            for name in os.listdir(real):
                attr = paramiko.SFTPAttributes.from_stat(
                    os.stat(os.path.join(real, name))
                )
                attr.filename = name
                out.append(attr)
            return out
        except OSError as e:
            return paramiko.SFTPServer.convert_errno(e.errno)

    def stat(self, path):
        try:
            return paramiko.SFTPAttributes.from_stat(os.stat(self._realpath(path)))
        except OSError as e:
            return paramiko.SFTPServer.convert_errno(e.errno)

    def lstat(self, path):
        try:
            return paramiko.SFTPAttributes.from_stat(os.lstat(self._realpath(path)))
        except OSError as e:
            return paramiko.SFTPServer.convert_errno(e.errno)

    def open(self, path, flags, attr):
        try:
            return SFTPHandle(self._realpath(path), flags)
        except OSError as e:
            return paramiko.SFTPServer.convert_errno(e.errno)

    def remove(self, path):
        try:
            os.remove(self._realpath(path))
            return paramiko.SFTP_OK
        except OSError as e:
            return paramiko.SFTPServer.convert_errno(e.errno)

    def rename(self, oldpath, newpath):
        try:
            os.rename(self._realpath(oldpath), self._realpath(newpath))
            return paramiko.SFTP_OK
        except OSError as e:
            return paramiko.SFTPServer.convert_errno(e.errno)

    def mkdir(self, path, attr):
        try:
            os.mkdir(self._realpath(path))
            return paramiko.SFTP_OK
        except OSError as e:
            return paramiko.SFTPServer.convert_errno(e.errno)

    def rmdir(self, path):
        try:
            os.rmdir(self._realpath(path))
            return paramiko.SFTP_OK
        except OSError as e:
            return paramiko.SFTPServer.convert_errno(e.errno)

    def chattr(self, path, attr):
        return paramiko.SFTP_OK

    def canonicalize(self, path):
        if not path or path == ".":
            return "/"
        if not path.startswith("/"):
            path = "/" + path
        return os.path.normpath(path).replace("\\", "/")


def make_sftp_interface(root_path):
    """Return an SFTPServerInterface subclass chrooted to root_path."""
    class Bound(SFTPServerInterface):
        ROOT = os.path.abspath(root_path)
    return Bound


class SSHServerInterface(paramiko.ServerInterface):
    """
    An SSH/SFTP server interface that handles the authentication phase using Paramiko.
    
    Accepts client connections only if the provided username and password match the 
    expected credentials configured for this active server session.
    """
    def __init__(self, username, password):
        self._user = username
        self._pass = password

    def check_channel_request(self, kind, chanid):
        if kind == "session":
            return paramiko.OPEN_SUCCEEDED
        return paramiko.OPEN_FAILED_ADMINISTRATIVELY_PROHIBITED

    def check_auth_password(self, username, password):
        if username == self._user and password == self._pass:
            return paramiko.AUTH_SUCCESSFUL
        return paramiko.AUTH_FAILED

    def check_auth_publickey(self, username, key):
        return paramiko.AUTH_FAILED

    def get_allowed_auths(self, username):
        return "password"


# ---------------------------------------------------------------------------
# Workers
# ---------------------------------------------------------------------------
class ServerWorker(QThread):
    """
    A threaded worker dedicated to hosting either an SFTP or an FTP server.
    
    Operates independently from the main GUI thread to prevent blockages. Handles incoming 
    connections, starts protocol-specific server instances, and emits real-time logs back 
    to the UI.
    """
    log_signal = Signal(str)

    def __init__(self, protocol, port, root_path, user, password):
        super().__init__()
        self.protocol = protocol
        self.port = port
        self.root_path = root_path
        self.user = user
        self.password = password
        self.running = True
        self.ftp_server_instance = None
        self._sock = None
        self._host_key = None
        self.error = None

        if self.protocol == "SFTP":
            try:
                self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                self._sock.bind(("0.0.0.0", self.port))
                self._sock.listen(10)
            except OSError as e:
                self.running = False
                self.error = str(e)

    def _handle_sftp_client(self, client_sock, addr):
        transport = None
        try:
            transport = paramiko.Transport(client_sock)
            transport.add_server_key(self._host_key)
            sftp_class = make_sftp_interface(self.root_path)
            transport.set_subsystem_handler("sftp", paramiko.SFTPServer, sftp_class)
            server_iface = SSHServerInterface(self.user, self.password)
            transport.start_server(server=server_iface)
            while transport.is_active() and self.running:
                time.sleep(0.5)
        except Exception as e:
            self.log_signal.emit(f"SFTP client error [{addr[0]}]: {e}")
        finally:
            if transport:
                transport.close()
            try:
                client_sock.close()
            except OSError:
                pass
            self.log_signal.emit(f"SFTP disconnected: {addr[0]}")

    def run(self):
        if self.error:
            self.log_signal.emit(f"Server start failed: {self.error}")
            return

        self.log_signal.emit(
            f"[{self.protocol}] Listening on port {self.port} — root: {self.root_path}"
        )

        if self.protocol == "FTP":
            authorizer = DummyAuthorizer()
            try:
                authorizer.add_user(
                    self.user, self.password, self.root_path, perm="elradfmwMT"
                )
                handler = FTPHandler
                handler.authorizer = authorizer
                self.ftp_server_instance = FTPServer(("0.0.0.0", self.port), handler)
                self.ftp_server_instance.serve_forever()
            except Exception as e:
                self.log_signal.emit(f"FTP Error: {e}")

        elif self.protocol == "SFTP":
            self.log_signal.emit("Generating RSA host key…")
            self._host_key = paramiko.RSAKey.generate(2048)
            self.log_signal.emit("SFTP Server ready.")
            while self.running:
                try:
                    self._sock.settimeout(1.0)
                    client_sock, addr = self._sock.accept()
                    self.log_signal.emit(f"SFTP client connected: {addr[0]}")
                    threading.Thread(
                        target=self._handle_sftp_client,
                        args=(client_sock, addr),
                        daemon=True,
                    ).start()
                except (TimeoutError, socket.timeout):
                    continue
                except OSError:
                    if self.running:
                        self.log_signal.emit("SFTP socket closed.")
                    break

    def stop(self):
        self.running = False
        if self.protocol == "FTP" and self.ftp_server_instance:
            self.ftp_server_instance.close_all()
        if self.protocol == "SFTP" and self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
        self.log_signal.emit("Server stopped.")


class ClientConnectWorker(QThread):
    """
    Handles background connection requests for both SFTP and FTP clients.
    
    Running connections on a separate thread ensures the GUI remains responsive. 
    It communicates success or failure directly back to the main UI thread via signals.
    """
    result_signal = Signal(bool, str)

    def __init__(self, protocol, host, port, user, password):
        super().__init__()
        self.protocol = protocol
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.sftp_client = None
        self.ssh_client = None
        self.ftp_client = None

    def run(self):
        try:
            if self.protocol == "SFTP":
                self.ssh_client = paramiko.SSHClient()
                self.ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                self.ssh_client.connect(
                    self.host, port=self.port,
                    username=self.user, password=self.password,
                    timeout=5,
                )
                self.sftp_client = self.ssh_client.open_sftp()
                self.result_signal.emit(True, "SFTP Connected")
            else:
                self.ftp_client = ftplib.FTP()
                self.ftp_client.connect(self.host, self.port, timeout=5)
                self.ftp_client.login(self.user, self.password)
                self.result_signal.emit(True, "FTP Connected")
        except (paramiko.SSHException, ftplib.Error, OSError, socket.error) as e:
            self.result_signal.emit(False, str(e))


class PauseableFile:
    """
    Wraps a file-like object (used in FTP transfers) to support pause and cancel operations.
    
    It intercepts read/write methods and uses thread synchronization events to block 
    the thread when paused, or raises an IOError to cleanly abort when cancelled.
    """

    def __init__(self, inner, worker):
        self._inner = inner
        self._w = worker

    def read(self, size):
        self._w.run_event.wait()
        if self._w.cancel_event.is_set():
            raise IOError("Cancelled")
        data = self._inner.read(size)
        self._w._b += len(data)
        self._w.report()
        return data

    def write(self, data):
        self._w.run_event.wait()
        if self._w.cancel_event.is_set():
            raise IOError("Cancelled")
        self._inner.write(data)
        self._w._b += len(data)
        self._w.report()


class TransferWorker(QThread):
    """
    Executes file uploads and downloads asynchronously.
    
    This worker handles both FTP and SFTP file operations. It calculates real-time 
    transfer metrics such as transfer rates, ETAs, and completion percentages. 
    It inherently supports pausing, resuming, and canceling active transfers.
    """
    progress_signal = Signal(str, int, str, str)  # id, percent, speed, remaining
    status_signal = Signal(str, str)               # id, status text
    finished_signal = Signal(str, bool)            # id, success

    def __init__(self, task_id, protocol, host, port, user, pwd,
                 local_p, remote_p, is_upload, size):
        super().__init__()
        self.t_id = task_id
        self.protocol = protocol
        self.host = host
        self.port = port
        self.user = user
        self.pwd = pwd
        self.local = local_p
        self.remote = remote_p
        self.is_upload = is_upload
        self.file_size = size

        self.run_event = threading.Event()
        self.run_event.set()
        self.cancel_event = threading.Event()

        self.start_t = 0.0
        self._b = 0
        self._total = size

    def pause(self):
        self.run_event.clear()
        self.status_signal.emit(self.t_id, "Paused")

    def resume(self):
        self.run_event.set()
        self.status_signal.emit(self.t_id, "Transferring...")

    def cancel(self):
        self.cancel_event.set()
        self.run_event.set()  # unblock any wait() so the thread can exit

    def report(self, override_total=None):
        if override_total is not None:
            self._total = override_total
        elapsed = max(time.time() - self.start_t, 0.001)
        bps = self._b / elapsed
        spd = f"{bps / (1024 * 1024):.2f} MB/s"
        remaining = (self._total - self._b) / bps if bps > 0 and self._total > self._b else 0
        m, s = divmod(int(remaining), 60)
        h, m = divmod(m, 60)
        rem = f"{h:02d}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"
        pct = min(int(self._b / self._total * 100), 100) if self._total > 0 else 0
        self.progress_signal.emit(self.t_id, pct, spd, rem)

    def run(self):
        try:
            self.status_signal.emit(self.t_id, "Connecting...")
            self.start_t = time.time()
            if self.protocol == "SFTP":
                self.do_sftp()
            else:
                self.do_ftp()

            if self.cancel_event.is_set():
                self.status_signal.emit(self.t_id, "Cancelled")
                self.finished_signal.emit(self.t_id, False)
            else:
                self.progress_signal.emit(self.t_id, 100, "Done", "00:00")
                self.status_signal.emit(self.t_id, "Complete")
                self.finished_signal.emit(self.t_id, True)
        except Exception as e:
            if self.cancel_event.is_set():
                self.status_signal.emit(self.t_id, "Cancelled")
            else:
                self.status_signal.emit(self.t_id, f"Error: {e}")
            self.finished_signal.emit(self.t_id, False)

    def transfer_loop(self, rd, wr, off):
        self._b = off
        while True:
            self.run_event.wait()
            if self.cancel_event.is_set():
                break
            chunk = rd.read(CHUNK_SIZE)
            if not chunk:
                break
            wr.write(chunk)
            self._b += len(chunk)
            self.report()

    def do_sftp(self):
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(
            self.host, port=self.port,
            username=self.user, password=self.pwd,
            timeout=10,
        )
        sftp = ssh.open_sftp()
        try:
            if not self.is_upload:  # Download
                off = os.path.getsize(self.local) if os.path.exists(self.local) else 0
                rem_sz = sftp.stat(self.remote).st_size
                if off > rem_sz:
                    off = 0
                self._total = rem_sz
                self.status_signal.emit(self.t_id, "Transferring...")
                with sftp.open(self.remote, "rb") as rf:
                    rf.seek(off)
                    with open(self.local, "ab" if off > 0 else "wb") as lf:
                        self.transfer_loop(rf, lf, off)
            else:  # Upload
                try:
                    rem_sz = sftp.stat(self.remote).st_size
                except (IOError, OSError):
                    rem_sz = 0
                off = rem_sz
                loc_sz = os.path.getsize(self.local)
                if off > loc_sz:
                    off = 0
                self._total = loc_sz
                self.status_signal.emit(self.t_id, "Transferring...")
                with open(self.local, "rb") as lf:
                    lf.seek(off)
                    with sftp.open(self.remote, "a" if off > 0 else "wb") as rf:
                        self.transfer_loop(lf, rf, off)
        finally:
            sftp.close()
            ssh.close()

    def do_ftp(self):
        ftp = ftplib.FTP()
        ftp.connect(self.host, self.port, timeout=10)
        ftp.login(self.user, self.pwd)
        try:
            self.status_signal.emit(self.t_id, "Transferring...")
            if not self.is_upload:  # Download
                off = os.path.getsize(self.local) if os.path.exists(self.local) else 0
                try:
                    rem_sz = ftp.size(self.remote)
                except ftplib.error_perm:
                    rem_sz = self.file_size
                if off > rem_sz:
                    off = 0
                self._b = off
                self._total = rem_sz
                self.start_t = time.time()
                with open(self.local, "ab" if off > 0 else "wb") as f:
                    ftp.retrbinary(f"RETR {self.remote}", PauseableFile(f, self).write, rest=off)
            else:  # Upload
                try:
                    rem_sz = ftp.size(self.remote)
                except ftplib.error_perm:
                    rem_sz = 0
                off = rem_sz or 0
                loc_sz = os.path.getsize(self.local)
                if off > loc_sz:
                    off = 0
                self._b = off
                self._total = loc_sz
                self.start_t = time.time()
                with open(self.local, "rb") as f:
                    f.seek(off)
                    cmd = f"APPE {self.remote}" if off > 0 else f"STOR {self.remote}"
                    ftp.storbinary(cmd, PauseableFile(f, self))
        finally:
            try:
                ftp.quit()
            except ftplib.Error:
                ftp.close()


# ---------------------------------------------------------------------------
# GUI
# ---------------------------------------------------------------------------
class SFTPApp(QMainWindow):
    """
    The main application window for the Nexus Portable Manager.
    
    This class configures the PySide6 UI, manages states for client connections, 
    handles user interactions, queues active file transfers, and controls the 
    dedicated file server configurations.
    """
    def __init__(self):
        super().__init__()
        self.setWindowTitle("Nexus Portable Manager")
        self.resize(1100, 800)
        self.apply_dark_theme()

        self.sm = SessionManager()
        self.workers = {}   # t_id -> TransferWorker
        self.ui_rows = {}   # t_id -> {row, p_bar, lbl_s, lbl_r, btn_p, btn_r, btn_c}

        # Client connection state
        self.sftp_client = None
        self.ssh_client = None
        self.ftp_client = None
        self.c_proto = "SFTP"
        self.c_host = ""
        self.c_port = 22
        self.c_user = ""
        self.c_pwd = ""
        self.c_local_p = os.path.abspath(os.curdir)
        self.c_remote_p = "/"

        # Server state
        self.s_local_p = os.path.abspath(os.curdir)
        self.server_worker = None

        self.tabs = QTabWidget()
        self.client_tab = QWidget()
        self.server_tab = QWidget()
        self.tabs.addTab(self.client_tab, "Client Workstation")
        self.tabs.addTab(self.server_tab, "Server Hosting")
        self.setCentralWidget(self.tabs)

        self.setup_client_ui()
        self.setup_server_ui()

    # ------------------------------------------------------------------
    def format_bytes(self, size):
        for unit in ["B", "KB", "MB", "GB"]:
            if size < 1024.0:
                return f"{size:.2f} {unit}"
            size /= 1024.0
        return f"{size:.2f} TB"

    def apply_dark_theme(self):
        self.setStyleSheet("""
            QMainWindow { background-color: #0b0e14; }
            QWidget { color: #F9FAFB; font-family: 'Segoe UI', sans-serif; font-size: 13px; }
            QTabWidget::pane { border: 1px solid #1f2937; background: #0b0e14; }
            QTabBar::tab { background: #1f2937; color: #9CA3AF; padding: 10px 20px;
                           border-top-left-radius: 4px; border-top-right-radius: 4px; margin-right: 2px; }
            QTabBar::tab:selected { background: #6366F1; color: white; font-weight: bold; }
            QLineEdit, QListWidget, QTextEdit, QComboBox {
                background: rgba(0,0,0,0.2); border: 1px solid #374151;
                padding: 6px; border-radius: 4px; color: #fff; }
            QLineEdit:focus, QListWidget:focus { border: 1px solid #6366F1; }
            QPushButton { background-color: #6366F1; color: white; border: none;
                          padding: 8px 16px; border-radius: 4px; font-weight: bold; }
            QPushButton:hover { background-color: #4F46E5; }
            QPushButton:disabled { background-color: #374151; color: #9CA3AF; }
            QRadioButton { color: #9CA3AF; font-weight: bold; }
            QRadioButton::indicator { width: 14px; height: 14px; border-radius: 7px;
                                      border: 2px solid #6366F1; background: transparent; }
            QRadioButton::indicator:checked { background: #6366F1; }
            QProgressBar { border: 1px solid #374151; border-radius: 4px; text-align: center;
                           color: white; font-weight: bold; background: rgba(0,0,0,0.3); }
            QProgressBar::chunk { background-color: #10B981; border-radius: 3px; }
            QTableWidget { background: rgba(0,0,0,0.2); border: 1px solid #374151; border-radius: 4px; }
            QHeaderView::section { background-color: #1f2937; padding: 4px;
                                   border: 1px solid #374151; font-weight: bold; }
        """)

    # ------------------------------------------------------------------
    # Session helpers
    # ------------------------------------------------------------------
    def refresh_sessions(self):
        self.cb_sessions.clear()
        self.cb_sessions.addItem("-- Load Session --")
        self.cb_sessions.addItems(self.sm.sessions.keys())

    def load_session(self):
        name = self.cb_sessions.currentText()
        if name in self.sm.sessions:
            s = self.sm.sessions[name]
            self.rad_cli_sftp.setChecked(s["proto"] == "SFTP")
            self.rad_cli_ftp.setChecked(s["proto"] != "SFTP")
            self.inp_host.setText(s["host"])
            self.inp_port.setText(str(s["port"]))
            self.inp_user.setText(s["user"])
            self.inp_pass.setText(s["pass"])

    def save_session(self):
        name = self.cb_sessions.currentText()
        if name in ("-- Load Session --", ""):
            name = self.inp_host.text() or "Unnamed"
        proto = "SFTP" if self.rad_cli_sftp.isChecked() else "FTP"
        data = {
            "proto": proto,
            "host": self.inp_host.text(),
            "port": self.inp_port.text(),
            "user": self.inp_user.text(),
            "pass": self.inp_pass.text(),
        }
        try:
            self.sm.save(name, data)
            self.refresh_sessions()
            QMessageBox.information(self, "Saved", f"Session '{name}' saved.")
        except RuntimeError as e:
            QMessageBox.critical(self, "Save Failed", str(e))

    # ------------------------------------------------------------------
    # Client UI setup
    # ------------------------------------------------------------------
    def setup_client_ui(self):
        layout = QVBoxLayout()

        # Row 1: sessions + protocol
        r1 = QHBoxLayout()
        self.cb_sessions = QComboBox()
        self.cb_sessions.setEditable(True)
        self.refresh_sessions()
        self.cb_sessions.currentIndexChanged.connect(self.load_session)
        btn_save = QPushButton("Save Session")
        btn_save.clicked.connect(self.save_session)
        self.rad_cli_sftp = QRadioButton("SFTP (Port 22)")
        self.rad_cli_ftp = QRadioButton("FTP (Port 21)")
        self.rad_cli_sftp.setChecked(True)
        r1.addWidget(self.cb_sessions)
        r1.addWidget(btn_save)
        r1.addStretch()
        r1.addWidget(self.rad_cli_sftp)
        r1.addWidget(self.rad_cli_ftp)

        # Row 2: connection fields
        r2 = QHBoxLayout()
        self.inp_host = QLineEdit("127.0.0.1")
        self.inp_host.setPlaceholderText("Host")
        self.inp_port = QLineEdit("22")
        self.inp_port.setPlaceholderText("Port")
        self.inp_user = QLineEdit()
        self.inp_user.setPlaceholderText("Username")
        self.inp_pass = QLineEdit()
        self.inp_pass.setPlaceholderText("Password")
        self.inp_pass.setEchoMode(QLineEdit.EchoMode.Password)
        self.btn_connect = QPushButton("Connect")
        self.btn_connect.clicked.connect(self.connect_client)
        self.btn_disconnect = QPushButton("Disconnect")
        self.btn_disconnect.clicked.connect(self.disconnect_client)
        self.btn_disconnect.hide()
        for w in [QLabel("Host:"), self.inp_host, QLabel("Port:"), self.inp_port,
                  QLabel("User:"), self.inp_user, QLabel("Pass:"), self.inp_pass,
                  self.btn_connect, self.btn_disconnect]:
            r2.addWidget(w)

        # Update port hint when protocol changes
        self.rad_cli_sftp.toggled.connect(
            lambda checked: self.inp_port.setText("22") if checked else None
        )
        self.rad_cli_ftp.toggled.connect(
            lambda checked: self.inp_port.setText("21") if checked else None
        )

        layout.addLayout(r1)
        layout.addLayout(r2)

        # File panes
        sp_l = QHBoxLayout()

        loc_l = QVBoxLayout()
        loc_l.addWidget(QLabel("Local Environment"))
        self.loc_path_lbl = QLabel(self.c_local_p)
        self.loc_path_lbl.setStyleSheet("color: #6366F1;")
        loc_l.addWidget(self.loc_path_lbl)
        self.loc_list = QListWidget()
        self.loc_list.setSelectionMode(QListWidget.SelectionMode.ExtendedSelection)
        self.loc_list.itemDoubleClicked.connect(self.loc_dir_clk)
        loc_l.addWidget(self.loc_list)
        sp_l.addLayout(loc_l)

        ctrl_l = QVBoxLayout()
        self.btn_up = QPushButton("Up >>")
        self.btn_up.clicked.connect(self.upload_sel)
        self.btn_dn = QPushButton("<< Down")
        self.btn_dn.clicked.connect(self.download_sel)
        ctrl_l.addStretch()
        ctrl_l.addWidget(self.btn_up)
        ctrl_l.addWidget(self.btn_dn)
        ctrl_l.addStretch()
        sp_l.addLayout(ctrl_l)

        rem_l = QVBoxLayout()
        rem_l.addWidget(QLabel("Remote Server"))
        self.rem_path_lbl = QLabel("/")
        self.rem_path_lbl.setStyleSheet("color: #6366F1;")
        rem_l.addWidget(self.rem_path_lbl)
        self.rem_list = QListWidget()
        self.rem_list.setSelectionMode(QListWidget.SelectionMode.ExtendedSelection)
        self.rem_list.itemDoubleClicked.connect(self.rem_dir_clk)
        rem_l.addWidget(self.rem_list)
        sp_l.addLayout(rem_l)

        layout.addLayout(sp_l, stretch=2)

        # Transfer queue table
        layout.addWidget(QLabel("Concurrent Transfer Queue"))
        self.q_table = QTableWidget(0, 5)
        self.q_table.setHorizontalHeaderLabels(
            ["Filename", "Direction", "Progress / Status", "Size", "Actions"]
        )
        for i, mode in enumerate([
            QHeaderView.ResizeMode.Stretch,
            QHeaderView.ResizeMode.ResizeToContents,
            QHeaderView.ResizeMode.Stretch,
            QHeaderView.ResizeMode.ResizeToContents,
            QHeaderView.ResizeMode.ResizeToContents,
        ]):
            self.q_table.horizontalHeader().setSectionResizeMode(i, mode)
        self.q_table.setFixedHeight(200)
        layout.addWidget(self.q_table)

        self.client_tab.setLayout(layout)
        self.ref_loc()

    # ------------------------------------------------------------------
    # Local file explorer
    # ------------------------------------------------------------------
    def ref_loc(self):
        self.loc_list.clear()
        self.loc_path_lbl.setText(self.c_local_p)
        self.loc_list.addItem("📁 ..")
        try:
            for f in sorted(os.listdir(self.c_local_p)):
                prefix = "📁 " if os.path.isdir(os.path.join(self.c_local_p, f)) else "📄 "
                self.loc_list.addItem(prefix + f)
        except OSError:
            pass

    def loc_dir_clk(self, item):
        name = item.text()[2:]
        if name == "..":
            self.c_local_p = os.path.dirname(self.c_local_p)
        else:
            p = os.path.join(self.c_local_p, name)
            if os.path.isdir(p):
                self.c_local_p = p
        self.ref_loc()

    # ------------------------------------------------------------------
    # Remote file explorer
    # ------------------------------------------------------------------
    def ref_rem(self):
        if not self.sftp_client and not self.ftp_client:
            return
        self.rem_list.clear()
        self.rem_path_lbl.setText(self.c_remote_p)
        self.rem_list.addItem("📁 ..")
        try:
            if self.c_proto == "SFTP":
                for item in sorted(
                    self.sftp_client.listdir_attr(self.c_remote_p),
                    key=lambda a: a.filename,
                ):
                    prefix = "📁 " if stat.S_ISDIR(item.st_mode) else "📄 "
                    self.rem_list.addItem(prefix + item.filename)
            else:
                self.ftp_client.cwd(self.c_remote_p)
                try:
                    for name, fts in self.ftp_client.mlsd():
                        if name not in (".", ".."):
                            prefix = "📁 " if fts.get("type") == "dir" else "📄 "
                            self.rem_list.addItem(prefix + name)
                except ftplib.error_perm:
                    def cb(line):
                        parts = line.split(maxsplit=8)
                        if len(parts) >= 9 and parts[8] not in (".", ".."):
                            prefix = "📁 " if parts[0].startswith("d") else "📄 "
                            self.rem_list.addItem(prefix + parts[8])
                    self.ftp_client.retrlines("LIST", cb)
        except Exception as e:
            QMessageBox.critical(self, "Browse Error", str(e))

    def rem_dir_clk(self, item):
        name = item.text()[2:]
        if name == "..":
            if self.c_remote_p not in ("/", "."):
                parts = self.c_remote_p.rstrip("/").rsplit("/", 1)
                self.c_remote_p = parts[0] if parts[0] else "/"
            self.ref_rem()
            return

        if self.c_proto == "SFTP":
            for a in self.sftp_client.listdir_attr(self.c_remote_p):
                if a.filename == name and stat.S_ISDIR(a.st_mode):
                    self.c_remote_p = self.c_remote_p.rstrip("/") + "/" + name
                    break
            self.ref_rem()
        else:
            new_path = self.c_remote_p.rstrip("/") + "/" + name
            try:
                self.ftp_client.cwd(new_path)
                self.c_remote_p = new_path
                self.ref_rem()
            except ftplib.Error:
                pass

    # ------------------------------------------------------------------
    # Client connection
    # ------------------------------------------------------------------
    def _parse_port(self, text):
        try:
            port = int(text)
        except ValueError:
            QMessageBox.critical(self, "Invalid Port", f"'{text}' is not a valid port number.")
            return None
        if not 1 <= port <= 65535:
            QMessageBox.critical(self, "Invalid Port", "Port must be between 1 and 65535.")
            return None
        return port

    def connect_client(self):
        port = self._parse_port(self.inp_port.text())
        if port is None:
            return
        self.btn_connect.setEnabled(False)
        self.btn_connect.setText("Connecting…")
        self.c_proto = "SFTP" if self.rad_cli_sftp.isChecked() else "FTP"
        self.c_host = self.inp_host.text()
        self.c_port = port
        self.c_user = self.inp_user.text()
        self.c_pwd = self.inp_pass.text()

        self.conn_worker = ClientConnectWorker(
            self.c_proto, self.c_host, self.c_port, self.c_user, self.c_pwd
        )
        self.conn_worker.result_signal.connect(self.on_conn_res)
        self.conn_worker.start()

    def on_conn_res(self, success, msg):
        self.btn_connect.setText("Connect")
        self.btn_connect.setEnabled(True)
        if success:
            self.sftp_client = self.conn_worker.sftp_client
            self.ssh_client = self.conn_worker.ssh_client
            self.ftp_client = self.conn_worker.ftp_client
            self.btn_connect.hide()
            self.btn_disconnect.show()
            self.c_remote_p = "/"
            self.ref_rem()
        else:
            QMessageBox.critical(self, "Connection Failed", msg)

    def disconnect_client(self):
        for w in list(self.workers.values()):
            w.cancel()
        if self.sftp_client:
            try:
                self.sftp_client.close()
            except Exception:
                pass
        if self.ssh_client:
            try:
                self.ssh_client.close()
            except Exception:
                pass
        if self.ftp_client:
            try:
                self.ftp_client.quit()
            except Exception:
                pass
        self.sftp_client = None
        self.ssh_client = None
        self.ftp_client = None
        self.btn_disconnect.hide()
        self.btn_connect.show()
        self.rem_list.clear()
        self.rem_path_lbl.setText("/")

    # ------------------------------------------------------------------
    # Transfers
    # ------------------------------------------------------------------
    def spawn_transfer(self, fname, is_upload):
        t_id = str(uuid.uuid4())
        lp = os.path.join(self.c_local_p, fname)
        rp = self.c_remote_p.rstrip("/") + "/" + fname
        sz = 0
        if is_upload:
            try:
                sz = os.path.getsize(lp)
            except OSError:
                pass
        else:
            try:
                if self.c_proto == "SFTP":
                    sz = self.sftp_client.stat(rp).st_size
                else:
                    sz = self.ftp_client.size(rp) or 0
            except Exception:
                pass

        r_idx = self.q_table.rowCount()
        self.q_table.insertRow(r_idx)

        # Column 0: filename
        self.q_table.setItem(r_idx, 0, QTableWidgetItem(fname))

        # Column 1: direction
        dir_item = QTableWidgetItem("Upload" if is_upload else "Download")
        dir_item.setForeground(Qt.GlobalColor.green if is_upload else Qt.GlobalColor.cyan)
        self.q_table.setItem(r_idx, 1, dir_item)

        # Column 2: progress widget
        prog_w = QWidget()
        pl = QHBoxLayout(prog_w)
        pl.setContentsMargins(2, 0, 2, 0)
        p_bar = QProgressBar()
        p_bar.setFixedHeight(18)
        p_bar.setRange(0, 100)
        lbl_s = QLabel("Connecting…")
        lbl_r = QLabel("--:--")
        pl.addWidget(p_bar, 2)
        pl.addWidget(lbl_s, 1)
        pl.addWidget(lbl_r, 1)
        self.q_table.setCellWidget(r_idx, 2, prog_w)

        # Column 3: size
        self.q_table.setItem(r_idx, 3, QTableWidgetItem(self.format_bytes(sz)))

        # Column 4: action buttons
        acts_w = QWidget()
        al = QHBoxLayout(acts_w)
        al.setContentsMargins(2, 0, 2, 0)
        al.setSpacing(4)
        btn_p = QPushButton("Pause")
        btn_r = QPushButton("Resume")
        btn_c = QPushButton("Cancel")
        btn_r.setEnabled(False)   # not paused initially
        al.addWidget(btn_p)
        al.addWidget(btn_r)
        al.addWidget(btn_c)
        self.q_table.setCellWidget(r_idx, 4, acts_w)

        # Store UI references
        self.ui_rows[t_id] = {
            "row": r_idx,
            "p_bar": p_bar,
            "lbl_s": lbl_s,
            "lbl_r": lbl_r,
            "btn_p": btn_p,
            "btn_r": btn_r,
            "btn_c": btn_c,
        }

        # Create worker
        w = TransferWorker(
            t_id, self.c_proto, self.c_host, self.c_port,
            self.c_user, self.c_pwd, lp, rp, is_upload, sz,
        )
        self.workers[t_id] = w

        btn_p.clicked.connect(lambda _, x=t_id: self.workers[x].pause() if x in self.workers else None)
        btn_r.clicked.connect(lambda _, x=t_id: self.workers[x].resume() if x in self.workers else None)
        btn_c.clicked.connect(lambda _, x=t_id: self.workers[x].cancel() if x in self.workers else None)

        w.progress_signal.connect(self.on_t_prog)
        w.status_signal.connect(self.on_t_stat)
        w.finished_signal.connect(lambda tid, sc: self.on_t_done(tid, sc, is_upload))
        w.start()

    def upload_sel(self):
        for item in self.loc_list.selectedItems():
            if not item.text().startswith("📁"):
                self.spawn_transfer(item.text()[2:], True)

    def download_sel(self):
        for item in self.rem_list.selectedItems():
            if not item.text().startswith("📁"):
                self.spawn_transfer(item.text()[2:], False)

    def on_t_prog(self, tid, pct, spd, rem):
        info = self.ui_rows.get(tid)
        if info is None:
            return
        try:
            info["p_bar"].setValue(pct)
            info["lbl_s"].setText(spd)
            info["lbl_r"].setText(rem)
        except RuntimeError:
            pass

    def on_t_stat(self, tid, status):
        info = self.ui_rows.get(tid)
        if info is None:
            return
        try:
            lbl_s = info["lbl_s"]
            lbl_r = info["lbl_r"]
            btn_p = info["btn_p"]
            btn_r = info["btn_r"]
            btn_c = info["btn_c"]

            if status == "Connecting...":
                lbl_s.setText("Connecting…")
                lbl_r.setText("--:--")
                btn_p.setEnabled(False)
                btn_r.setEnabled(False)
                btn_c.setEnabled(True)
            elif status == "Transferring...":
                btn_p.setEnabled(True)
                btn_r.setEnabled(False)
                btn_c.setEnabled(True)
            elif status == "Paused":
                lbl_s.setText("Paused")
                lbl_r.setText("--:--")
                btn_p.setEnabled(False)
                btn_r.setEnabled(True)
                btn_c.setEnabled(True)
            elif status in ("Complete", "Cancelled") or status.startswith("Error:"):
                lbl_s.setText(status)
                lbl_r.setText("")
                btn_p.setEnabled(False)
                btn_r.setEnabled(False)
                btn_c.setEnabled(False)
        except RuntimeError:
            pass

    def on_t_done(self, tid, success, is_upload):
        info = self.ui_rows.get(tid)
        if info is not None:
            try:
                info["btn_p"].setEnabled(False)
                info["btn_r"].setEnabled(False)
                info["btn_c"].setEnabled(False)
                if success:
                    info["p_bar"].setValue(100)
                    info["lbl_s"].setText("Done")
                    info["lbl_r"].setText("00:00")
            except RuntimeError:
                pass
        if tid in self.workers:
            del self.workers[tid]
        if success:
            if is_upload:
                self.ref_rem()
            else:
                self.ref_loc()

    # ------------------------------------------------------------------
    # Server UI
    # ------------------------------------------------------------------
    def setup_server_ui(self):
        ly = QVBoxLayout()

        h = QHBoxLayout()
        self.rad_s_sftp = QRadioButton("SFTP (port 2222)")
        self.rad_s_ftp = QRadioButton("FTP (port 2121)")
        self.rad_s_sftp.setChecked(True)
        h.addWidget(QLabel("Protocol:"))
        h.addWidget(self.rad_s_sftp)
        h.addWidget(self.rad_s_ftp)
        h.addStretch()
        ly.addLayout(h)

        c = QHBoxLayout()
        self.srv_port = QLineEdit("2222")
        self.srv_user = QLineEdit("admin")
        self.srv_user.setPlaceholderText("Username")
        self.srv_pwd = QLineEdit("password")
        self.srv_pwd.setPlaceholderText("Password")
        self.btn_s_start = QPushButton("Start Server")
        self.btn_s_start.clicked.connect(self.srv_start)
        self.btn_s_stop = QPushButton("Stop Server")
        self.btn_s_stop.clicked.connect(self.srv_stop)
        self.btn_s_stop.hide()
        for w in [QLabel("Port:"), self.srv_port, QLabel("User:"), self.srv_user,
                  QLabel("Pass:"), self.srv_pwd, self.btn_s_start, self.btn_s_stop]:
            c.addWidget(w)
        ly.addLayout(c)

        # Auto-update port field on protocol toggle
        self.rad_s_sftp.toggled.connect(
            lambda checked: self.srv_port.setText("2222") if checked else None
        )
        self.rad_s_ftp.toggled.connect(
            lambda checked: self.srv_port.setText("2121") if checked else None
        )

        sl = QHBoxLayout()
        m = QVBoxLayout()
        m.addWidget(QLabel("Root Directory"))
        self.srv_path_lbl = QLabel(self.s_local_p)
        self.srv_path_lbl.setStyleSheet("color: #10B981;")
        b = QHBoxLayout()
        b.addWidget(self.srv_path_lbl)
        btn_br = QPushButton("Browse…")
        btn_br.clicked.connect(self.srv_chg_dir)
        b.addWidget(btn_br)
        m.addLayout(b)
        self.srv_loc_list = QListWidget()
        self.srv_loc_list.itemDoubleClicked.connect(self.srv_dir_clk)
        m.addWidget(self.srv_loc_list)
        sl.addLayout(m, stretch=1)

        lg = QVBoxLayout()
        lg.addWidget(QLabel("Server Log"))
        self.srv_log = QTextEdit()
        self.srv_log.setReadOnly(True)
        lg.addWidget(self.srv_log)
        sl.addLayout(lg, stretch=1)

        ly.addLayout(sl)
        self.server_tab.setLayout(ly)
        self.srv_ref()

    def srv_chg_dir(self):
        d = QFileDialog.getExistingDirectory(self, "Select Root Directory")
        if d:
            self.s_local_p = d
            self.srv_ref()

    def srv_ref(self):
        self.srv_loc_list.clear()
        self.srv_path_lbl.setText(self.s_local_p)
        self.srv_loc_list.addItem("📁 ..")
        try:
            for f in sorted(os.listdir(self.s_local_p)):
                prefix = "📁 " if os.path.isdir(os.path.join(self.s_local_p, f)) else "📄 "
                self.srv_loc_list.addItem(prefix + f)
        except OSError:
            pass

    def srv_dir_clk(self, item):
        name = item.text()[2:]
        if name == "..":
            self.s_local_p = os.path.dirname(self.s_local_p)
        else:
            p = os.path.join(self.s_local_p, name)
            if os.path.isdir(p):
                self.s_local_p = p
        self.srv_ref()

    def srv_start(self):
        port = self._parse_port(self.srv_port.text())
        if port is None:
            return
        if not os.path.isdir(self.s_local_p):
            QMessageBox.critical(self, "Invalid Path", "Root directory does not exist.")
            return
        proto = "SFTP" if self.rad_s_sftp.isChecked() else "FTP"
        self.server_worker = ServerWorker(
            proto, port, self.s_local_p,
            self.srv_user.text(), self.srv_pwd.text(),
        )
        self.server_worker.log_signal.connect(self.srv_logger)
        self.server_worker.start()
        self.btn_s_start.hide()
        self.btn_s_stop.show()

    def srv_stop(self):
        if self.server_worker:
            self.server_worker.stop()
            self.server_worker = None
        self.btn_s_start.show()
        self.btn_s_stop.hide()

    def srv_logger(self, msg):
        self.srv_log.append(f"> {msg}")


if __name__ == "__main__":
    app = QApplication(sys.argv)
    window = SFTPApp()
    window.show()
    sys.exit(app.exec())
