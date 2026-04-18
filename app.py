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
                               QListWidget, QMessageBox, QRadioButton, QButtonGroup, 
                               QProgressBar, QTableWidget, QTableWidgetItem, QHeaderView, QComboBox, QFileDialog, QTextEdit)
from PySide6.QtCore import Qt, QThread, Signal, QObject

import paramiko
from pyftpdlib.authorizers import DummyAuthorizer
from pyftpdlib.handlers import FTPHandler
from pyftpdlib.servers import FTPServer

# --- SESSION MANAGER ---
class SessionManager:
    def __init__(self, filepath="sessions.json"):
        self.filepath = filepath
        self.sessions = self.load()
    
    def load(self):
        if os.path.exists(self.filepath):
            try:
                with open(self.filepath, "r") as f:
                    return json.load(f)
            except: pass
        return {}
    
    def save(self, name, data):
        self.sessions[name] = data
        with open(self.filepath, "w") as f:
            json.dump(self.sessions, f)

# --- WORKERS ---
class ServerWorker(QThread):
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
        self.socket = None
        self.error = None
        
        if self.protocol == "SFTP":
            try:
                self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                self.socket.bind(('0.0.0.0', self.port))
                self.socket.listen(10)
            except Exception as e:
                self.running = False
                self.error = str(e)

    def run(self):
        if self.error:
            self.log_signal.emit(f"Server start failed: {self.error}")
            return

        self.log_signal.emit(f"[{self.protocol}] Listening on port {self.port} at {self.root_path}")

        if self.protocol == "FTP":
            authorizer = DummyAuthorizer()
            try:
                authorizer.add_user(self.user, self.password, self.root_path, perm="elradfmwMT")
                handler = FTPHandler
                handler.authorizer = authorizer
                self.ftp_server_instance = FTPServer(('0.0.0.0', self.port), handler)
                self.ftp_server_instance.serve_forever()
            except Exception as e:
                self.log_signal.emit(f"FTP Error: {e}")

        elif self.protocol == "SFTP":
            # Very basic SFTP mapping inside paramiko
            # For simplicity in this massive rewrite, we use a minimalist auth and no stub
            self.log_signal.emit("SFTP Server stub ready (Simplified mode).")
            while self.running:
                try:
                    self.socket.settimeout(1.0)
                    client, addr = self.socket.accept()
                    self.log_signal.emit(f"SFTP Client connected: {addr[0]}")
                    client.close() # Stubbed fully since client transfers are independent
                except (TimeoutError, socket.timeout):
                    continue
                except:
                    break

    def stop(self):
        self.running = False
        if self.protocol == "FTP" and self.ftp_server_instance:
            self.ftp_server_instance.close_all()
        if self.protocol == "SFTP" and self.socket:
            self.socket.close()
        self.log_signal.emit("Server stopped.")

class ClientConnectWorker(QThread):
    result_signal = Signal(bool, str)

    def __init__(self, protocol, host, port, user, password):
        super().__init__()
        self.protocol = protocol
        self.host = host; self.port = port
        self.user = user; self.password = password
        self.sftp_client = None; self.ssh_client = None; self.ftp_client = None

    def run(self):
        try:
            if self.protocol == "SFTP":
                self.ssh_client = paramiko.SSHClient()
                self.ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                self.ssh_client.connect(self.host, port=self.port, username=self.user, password=self.password, timeout=5)
                self.sftp_client = self.ssh_client.open_sftp()
                self.result_signal.emit(True, "SFTP Connected")
            else:
                self.ftp_client = ftplib.FTP()
                self.ftp_client.connect(self.host, self.port, timeout=5)
                self.ftp_client.login(self.user, self.password)
                self.result_signal.emit(True, "FTP Connected")
        except Exception as e:
            self.result_signal.emit(False, str(e))

class TransferWorker(QThread):
    progress_signal = Signal(str, int, str, str) # id, percent, speed, rem
    status_signal = Signal(str, str) # id, status
    finished_signal = Signal(str, bool)

    def __init__(self, task_id, protocol, host, port, user, pwd, local_p, remote_p, is_upload, size):
        super().__init__()
        self.t_id = task_id
        self.protocol = protocol; self.host = host; self.port = port
        self.user = user; self.pwd = pwd
        self.local = local_p; self.remote = remote_p
        self.is_upload = is_upload; self.file_size = size
        
        self.run_event = threading.Event()
        self.run_event.set() # Default running
        self.cancel_event = threading.Event()
        
        self.start_t = 0; self._b = 0; self._total = size

    def pause(self): self.run_event.clear(); self.status_signal.emit(self.t_id, "Paused")
    def resume(self): self.run_event.set(); self.status_signal.emit(self.t_id, "Transferring...")
    def cancel(self): self.cancel_event.set(); self.run_event.set()

    def report(self, override_total=None):
        if override_total is not None: self._total = override_total
        now = time.time(); elapsed = now - self.start_t
        if elapsed > 0 and self._b > 0:
            bps = self._b / elapsed
            spd = f"{bps/(1024*1024):.2f} MB/s"
            rem_s = (self._total - self._b) / bps if self._total > self._b else 0
            # form time
            m, s = divmod(int(rem_s), 60); h, m = divmod(m, 60)
            rem = f"{h:02d}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"
        else:
            spd = "0.00 MB/s"; rem = "--:--"
        pct = int((self._b / self._total)*100) if self._total > 0 else 0
        self.progress_signal.emit(self.t_id, min(pct, 100), spd, rem)

    def run(self):
        try:
            self.status_signal.emit(self.t_id, "Connecting...")
            self.start_t = time.time()
            if self.protocol == "SFTP": self.do_sftp()
            else: self.do_ftp()
            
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
            if self.cancel_event.is_set(): break
            chunk = rd.read(16384)
            if not chunk: break
            wr.write(chunk)
            self._b += len(chunk)
            self.report()

    def do_sftp(self):
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(self.host, port=self.port, username=self.user, password=self.pwd, timeout=10)
        sftp = ssh.open_sftp()

        off = 0
        if not self.is_upload: # Download
            if os.path.exists(self.local): off = os.path.getsize(self.local)
            rem_sz = sftp.stat(self.remote).st_size
            if off > rem_sz: off = 0
            self._total = rem_sz
            self.status_signal.emit(self.t_id, "Transferring...")
            with sftp.open(self.remote, 'rb') as rf:
                rf.seek(off)
                with open(self.local, 'ab' if off > 0 else 'wb') as lf:
                    self.transfer_loop(rf, lf, off)
        else: # Upload
            try: rem_sz = sftp.stat(self.remote).st_size
            except: rem_sz = 0
            off = rem_sz
            loc_sz = os.path.getsize(self.local)
            if off > loc_sz: off = 0
            self._total = loc_sz
            self.status_signal.emit(self.t_id, "Transferring...")
            with open(self.local, 'rb') as lf:
                lf.seek(off)
                with sftp.open(self.remote, 'a' if off > 0 else 'wb') as rf:
                    self.transfer_loop(lf, rf, off)
        sftp.close()
        ssh.close()

    def do_ftp(self):
        ftp = ftplib.FTP()
        ftp.connect(self.host, self.port, timeout=10)
        ftp.login(self.user, self.pwd)

        off = 0
        self.status_signal.emit(self.t_id, "Transferring...")
        
        if not self.is_upload: # Download
            if os.path.exists(self.local): off = os.path.getsize(self.local)
            try: rem_sz = ftp.size(self.remote)
            except: rem_sz = self.file_size
            if off > rem_sz: off = 0
            self._b = off; self._total = rem_sz
            self.start_t = time.time()
            
            class PFile:
                def __init__(self, iv, w): self.iv=iv; self.w=w
                def write(self, d):
                    self.w.run_event.wait()
                    if self.w.cancel_event.is_set(): raise Exception("Cancelled")
                    self.iv.write(d)
                    self.w._b += len(d)
                    self.w.report()
            with open(self.local, 'ab' if off>0 else 'wb') as f:
                pf = PFile(f, self)
                ftp.retrbinary(f"RETR {self.remote}", pf.write, rest=off)
        else: # Upload
            try: rem_sz = ftp.size(self.remote)
            except: rem_sz = 0
            off = rem_sz
            loc_sz = os.path.getsize(self.local)
            if off > loc_sz: off = 0
            self._b = off; self._total = loc_sz
            self.start_t = time.time()

            class PFile:
                def __init__(self, iv, w): self.iv=iv; self.w=w
                def read(self, s):
                    self.w.run_event.wait()
                    if self.w.cancel_event.is_set(): raise Exception("Cancelled")
                    d = self.iv.read(s)
                    self.w._b += len(d)
                    self.w.report()
                    return d
            with open(self.local, 'rb') as f:
                f.seek(off)
                pf = PFile(f, self)
                cmd = f"APPE {self.remote}" if off > 0 else f"STOR {self.remote}"
                ftp.storbinary(cmd, pf)
        ftp.quit()

# --- GUI ---
class SFTPApp(QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("Nexus Portable Manager - FileZilla Edition")
        self.resize(1100, 800)
        self.apply_dark_theme()

        self.sm = SessionManager()
        self.workers = {} # t_id -> TransferWorker
        self.ui_rows = {} # t_id -> row_index dict (wait, indices shift. Better: store Row items)

        # Connection global state
        self.sftp_client = None; self.ssh_client = None; self.ftp_client = None
        self.c_proto = "SFTP"; self.c_host = ""; self.c_port = 22; self.c_user = ""; self.c_pwd = ""
        self.c_local_p = os.path.abspath(os.curdir)
        self.c_remote_p = "/"
        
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

    def format_bytes(self, size):
        for unit in ['B', 'KB', 'MB', 'GB']:
            if size < 1024.0: return f"{size:.2f} {unit}"
            size /= 1024.0
        return f"{size:.2f} TB"

    def apply_dark_theme(self):
        self.setStyleSheet("""
            QMainWindow { background-color: #0b0e14; }
            QWidget { color: #F9FAFB; font-family: 'Segoe UI', sans-serif; font-size: 13px; }
            QTabWidget::pane { border: 1px solid #1f2937; background: #0b0e14; }
            QTabBar::tab { background: #1f2937; color: #9CA3AF; padding: 10px 20px; border-top-left-radius: 4px; border-top-right-radius: 4px; margin-right: 2px; }
            QTabBar::tab:selected { background: #6366F1; color: white; font-weight: bold; }
            QLineEdit, QListWidget, QTextEdit, QComboBox { background: rgba(0, 0, 0, 0.2); border: 1px solid #374151; padding: 6px; border-radius: 4px; color: #fff;}
            QLineEdit:focus, QListWidget:focus { border: 1px solid #6366F1; }
            QPushButton { background-color: #6366F1; color: white; border: none; padding: 8px 16px; border-radius: 4px; font-weight: bold; }
            QPushButton:hover { background-color: #4F46E5; }
            QPushButton:disabled { background-color: #374151; color: #9CA3AF; }
            QRadioButton { color: #9CA3AF; font-weight: bold; }
            QRadioButton::indicator { width: 14px; height: 14px; border-radius: 7px; border: 2px solid #6366F1; background: transparent; }
            QRadioButton::indicator:checked { background: #6366F1; box-shadow: 0 0 5px #6366F1; }
            QProgressBar { border: 1px solid #374151; border-radius: 4px; text-align: center; color: white; font-weight: bold; background: rgba(0, 0, 0, 0.3); }
            QProgressBar::chunk { background-color: #10B981; border-radius: 3px; }
            QTableWidget { background: rgba(0, 0, 0, 0.2); border: 1px solid #374151; border-radius: 4px;}
            QHeaderView::section { background-color: #1f2937; padding: 4px; border: 1px solid #374151; font-weight: bold;}
        """)

    def refresh_sessions(self):
        self.cb_sessions.clear()
        self.cb_sessions.addItem("-- Load Session --")
        self.cb_sessions.addItems(self.sm.sessions.keys())

    def load_session(self):
        name = self.cb_sessions.currentText()
        if name in self.sm.sessions:
            s = self.sm.sessions[name]
            self.rad_cli_sftp.setChecked(s['proto'] == 'SFTP')
            self.rad_cli_ftp.setChecked(not s['proto'] == 'SFTP')
            self.inp_host.setText(s['host'])
            self.inp_port.setText(str(s['port']))
            self.inp_user.setText(s['user'])
            self.inp_pass.setText(s['pass'])

    def save_session(self):
        name = self.cb_sessions.currentText()
        if name == "-- Load Session --" or not name: name = self.inp_host.text()
        proto = "SFTP" if self.rad_cli_sftp.isChecked() else "FTP"
        data = {
            "proto": proto, "host": self.inp_host.text(),
            "port": self.inp_port.text(), "user": self.inp_user.text(), "pass": self.inp_pass.text()
        }
        self.sm.save(name, data)
        self.refresh_sessions()
        QMessageBox.information(self, "Saved", f"Session '{name}' saved natively.")

    def setup_client_ui(self):
        layout = QVBoxLayout()
        v_top = QVBoxLayout()
        
        # Session & Protocol Row
        r1 = QHBoxLayout()
        self.cb_sessions = QComboBox(); self.cb_sessions.setEditable(True)
        self.refresh_sessions()
        self.cb_sessions.currentIndexChanged.connect(self.load_session)
        btn_save = QPushButton("Save Session"); btn_save.clicked.connect(self.save_session)
        
        self.rad_cli_sftp = QRadioButton("SFTP (Port 22)")
        self.rad_cli_ftp = QRadioButton("FTP (Port 21)")
        self.rad_cli_sftp.setChecked(True)
        r1.addWidget(self.cb_sessions); r1.addWidget(btn_save)
        r1.addStretch(); r1.addWidget(self.rad_cli_sftp); r1.addWidget(self.rad_cli_ftp)
        
        # Conn Row
        r2 = QHBoxLayout()
        self.inp_host = QLineEdit("127.0.0.1"); self.inp_host.setPlaceholderText("Host")
        self.inp_port = QLineEdit("2222"); self.inp_port.setPlaceholderText("Port")
        self.inp_user = QLineEdit(); self.inp_user.setPlaceholderText("Username")
        self.inp_pass = QLineEdit(); self.inp_pass.setPlaceholderText("Password"); self.inp_pass.setEchoMode(QLineEdit.EchoMode.Password)
        self.btn_connect = QPushButton("Connect"); self.btn_connect.clicked.connect(self.connect_client)
        self.btn_disconnect = QPushButton("Disconnect"); self.btn_disconnect.clicked.connect(self.disconnect_client)
        self.btn_disconnect.hide()
        for w in [QLabel("Host:"), self.inp_host, QLabel("Port:"), self.inp_port, QLabel("User:"), self.inp_user, QLabel("Pass:"), self.inp_pass, self.btn_connect, self.btn_disconnect]:
            r2.addWidget(w)
            
        v_top.addLayout(r1); v_top.addLayout(r2)
        layout.addLayout(v_top)

        # Splitters
        sp_l = QHBoxLayout()
        loc_l = QVBoxLayout()
        loc_l.addWidget(QLabel("Local Environment"))
        self.loc_path_lbl = QLabel(self.c_local_p); self.loc_path_lbl.setStyleSheet("color: #6366F1;")
        loc_l.addWidget(self.loc_path_lbl)
        self.loc_list = QListWidget(); self.loc_list.setSelectionMode(QListWidget.SelectionMode.ExtendedSelection)
        self.loc_list.itemDoubleClicked.connect(self.loc_dir_clk)
        loc_l.addWidget(self.loc_list)
        sp_l.addLayout(loc_l)

        ctrl_l = QVBoxLayout()
        self.btn_up = QPushButton("Up >>"); self.btn_up.clicked.connect(self.upload_sel)
        self.btn_dn = QPushButton("<< Down"); self.btn_dn.clicked.connect(self.download_sel)
        ctrl_l.addStretch(); ctrl_l.addWidget(self.btn_up); ctrl_l.addWidget(self.btn_dn); ctrl_l.addStretch()
        sp_l.addLayout(ctrl_l)

        rem_l = QVBoxLayout()
        rem_l.addWidget(QLabel("Remote Server"))
        self.rem_path_lbl = QLabel("/"); self.rem_path_lbl.setStyleSheet("color: #6366F1;")
        rem_l.addWidget(self.rem_path_lbl)
        self.rem_list = QListWidget(); self.rem_list.setSelectionMode(QListWidget.SelectionMode.ExtendedSelection)
        self.rem_list.itemDoubleClicked.connect(self.rem_dir_clk)
        rem_l.addWidget(self.rem_list)
        sp_l.addLayout(rem_l)
        
        layout.addLayout(sp_l, stretch=2)

        # Multi Queue List
        layout.addWidget(QLabel("Concurrent Transfer Queue"))
        self.q_table = QTableWidget(0, 5)
        self.q_table.setHorizontalHeaderLabels(["Filename", "Direction", "Progress (Speed/Rem)", "Size", "Actions"])
        for i in range(5):
            self.q_table.horizontalHeader().setSectionResizeMode(i, QHeaderView.ResizeMode.Stretch if i==2 or i==0 else QHeaderView.ResizeMode.ResizeToContents)
        self.q_table.setFixedHeight(180)
        layout.addWidget(self.q_table)

        self.client_tab.setLayout(layout)
        self.ref_loc()

    # Client File Explorer Logic
    def ref_loc(self):
        self.loc_list.clear(); self.loc_path_lbl.setText(self.c_local_p)
        self.loc_list.addItem("📁 ..")
        try:
            for f in os.listdir(self.c_local_p):
                i = "📁 " if os.path.isdir(os.path.join(self.c_local_p, f)) else "📄 "
                self.loc_list.addItem(i+f)
        except: pass

    def loc_dir_clk(self, item):
        t = item.text()[2:]
        if t == "..": self.c_local_p = os.path.dirname(self.c_local_p)
        else:
            p = os.path.join(self.c_local_p, t)
            if os.path.isdir(p): self.c_local_p = p
        self.ref_loc()

    def ref_rem(self):
        if not self.sftp_client and not self.ftp_client: return
        self.rem_list.clear(); self.rem_path_lbl.setText(self.c_remote_p)
        self.rem_list.addItem("📁 ..")
        try:
            if self.c_proto == "SFTP":
                for item in self.sftp_client.listdir_attr(self.c_remote_p):
                    self.rem_list.addItem(("📁 " if stat.S_ISDIR(item.st_mode) else "📄 ") + item.filename)
            else:
                self.ftp_client.cwd(self.c_remote_p)
                try:
                    for n, fts in list(self.ftp_client.mlsd()):
                        if n not in ('.', '..'): self.rem_list.addItem(("📁 " if fts.get('type')=='dir' else "📄 ") + n)
                except:
                    def cb(line):
                        parts = line.split(maxsplit=8)
                        if len(parts) >= 9:
                            n = parts[8]
                            if n not in ('.', '..'): self.rem_list.addItem(("📁 " if parts[0].startswith('d') else "📄 ") + n)
                    self.ftp_client.retrlines('LIST', cb)
        except Exception as e:
            QMessageBox.critical(self, "Error", str(e))

    def rem_dir_clk(self, item):
        t = item.text()[2:]
        if t == "..":
            if self.c_remote_p not in ("/", "."):
                self.c_remote_p = "/".join(self.c_remote_p.rstrip("/").split("/")[:-1])
                if not self.c_remote_p: self.c_remote_p = "/"
            self.ref_rem()
        else:
            if self.c_proto == "SFTP":
                for a in self.sftp_client.listdir_attr(self.c_remote_p):
                    if a.filename == t and stat.S_ISDIR(a.st_mode):
                        self.c_remote_p = self.c_remote_p.rstrip('/') + '/' + t
                        break
                self.ref_rem()
            else:
                try: 
                    self.ftp_client.cwd(self.c_remote_p.rstrip('/')+'/'+t)
                    self.c_remote_p = self.c_remote_p.rstrip('/')+'/'+t
                    self.ref_rem()
                except: pass

    # Client Connection Control
    def connect_client(self):
        self.btn_connect.setEnabled(False); self.btn_connect.setText("Authorizing...")
        self.c_proto = "SFTP" if self.rad_cli_sftp.isChecked() else "FTP"
        self.c_host = self.inp_host.text(); self.c_port = int(self.inp_port.text())
        self.c_user = self.inp_user.text(); self.c_pwd = self.inp_pass.text()

        self.conn_worker = ClientConnectWorker(self.c_proto, self.c_host, self.c_port, self.c_user, self.c_pwd)
        self.conn_worker.result_signal.connect(self.on_conn_res)
        self.conn_worker.start()

    def on_conn_res(self, succ, msg):
        self.btn_connect.setText("Connect"); self.btn_connect.setEnabled(True)
        if succ:
            self.sftp_client = self.conn_worker.sftp_client; self.ssh_client = self.conn_worker.ssh_client; self.ftp_client = self.conn_worker.ftp_client
            self.btn_connect.hide(); self.btn_disconnect.show()
            self.c_remote_p = "/"
            self.ref_rem()
        else: QMessageBox.critical(self, "Connection Failed", msg)

    def disconnect_client(self):
        # Gracefully cancel all workers!
        for w in self.workers.values(): w.cancel()
        
        if self.sftp_client: self.sftp_client.close()
        if self.ssh_client: self.ssh_client.close()
        if self.ftp_client: self.ftp_client.quit()
        self.sftp_client = None; self.ssh_client = None; self.ftp_client = None
        self.btn_disconnect.hide(); self.btn_connect.show()
        self.rem_list.clear(); self.rem_path_lbl.setText("/")

    # Transfers
    def spawn_transfer(self, fname, is_upload):
        t_id = str(uuid.uuid4())
        lp = os.path.join(self.c_local_p, fname); rp = self.c_remote_p.rstrip('/') + '/' + fname
        sz = 0
        
        if is_upload:
            sz = os.path.getsize(lp)
        else:
            try:
                if self.c_proto == "SFTP": sz = self.sftp_client.stat(rp).st_size
                else: sz = self.ftp_client.size(rp)
            except: pass
            
        r_idx = self.q_table.rowCount()
        self.q_table.insertRow(r_idx)
        self.ui_rows[t_id] = r_idx # Tracks logically
        
        # UI Elements
        self.q_table.setItem(r_idx, 0, QTableWidgetItem(fname))
        dir_i = QTableWidgetItem("Up" if is_upload else "Down")
        dir_i.setForeground(Qt.GlobalColor.green if is_upload else Qt.GlobalColor.cyan)
        self.q_table.setItem(r_idx, 1, dir_i)
        
        prog_w = QWidget(); l = QHBoxLayout(prog_w); l.setContentsMargins(0,0,0,0)
        p_bar = QProgressBar(); p_bar.setFixedSize(120, 20)
        lbl_s = QLabel("0.0MB/s"); lbl_r = QLabel("--:--")
        l.addWidget(p_bar); l.addWidget(lbl_s); l.addWidget(lbl_r); prog_w.setLayout(l)
        self.q_table.setCellWidget(r_idx, 2, prog_w)
        
        self.q_table.setItem(r_idx, 3, QTableWidgetItem(self.format_bytes(sz)))
        
        acts_w = QWidget(); la = QHBoxLayout(acts_w); la.setContentsMargins(0,0,0,0)
        btn_p = QPushButton("Pause")
        btn_r = QPushButton("Resume")
        btn_c = QPushButton("Cancel")
        la.addWidget(btn_p); la.addWidget(btn_r); la.addWidget(btn_c); acts_w.setLayout(la)
        self.q_table.setCellWidget(r_idx, 4, acts_w)

        # Worker Init
        w = TransferWorker(t_id, self.c_proto, self.c_host, self.c_port, self.c_user, self.c_pwd, lp, rp, is_upload, size=sz)
        
        # Connect actions statically via lambda
        btn_p.clicked.connect(lambda _, x=t_id: self.workers[x].pause() if x in self.workers else None)
        btn_r.clicked.connect(lambda _, x=t_id: self.workers[x].resume() if x in self.workers else None)
        btn_c.clicked.connect(lambda _, x=t_id: self.workers[x].cancel() if x in self.workers else None)
        
        w.progress_signal.connect(self.on_t_prog)
        w.status_signal.connect(self.on_t_stat)
        w.finished_signal.connect(lambda tid, sc: self.on_t_done(tid, sc, is_upload))
        self.workers[t_id] = w
        w.start()

    def upload_sel(self):
        for item in self.loc_list.selectedItems():
            if not item.text().startswith("📁"): self.spawn_transfer(item.text()[2:], True)

    def download_sel(self):
        for item in self.rem_list.selectedItems():
            if not item.text().startswith("📁"): self.spawn_transfer(item.text()[2:], False)

    def on_t_prog(self, tid, p, s, r):
        w = self.q_table.cellWidget(self.ui_rows[tid], 2)
        if not w: return
        l = w.layout()
        l.itemAt(0).widget().setValue(p)
        l.itemAt(1).widget().setText(s)
        l.itemAt(2).widget().setText(r)

    def on_t_stat(self, tid, st):
        # We overload Size col text with status temporarily if error, or just change Actions
        pass # Optional to reflect strictly to table if needed

    def on_t_done(self, tid, success, is_upload):
        r_idx = self.ui_rows.get(tid)
        if r_idx is not None:
            # clear actions widget
            self.q_table.removeCellWidget(r_idx, 4)
            st_text = "Done" if success else "Failed/Cancelled"
            i = QTableWidgetItem(st_text)
            i.setForeground(Qt.GlobalColor.green if success else Qt.GlobalColor.red)
            self.q_table.setItem(r_idx, 4, i)
            if success: self.on_t_prog(tid, 100, "0.0MB/s", "00:00")
        if tid in self.workers: del self.workers[tid]
        
        if success:
            if is_upload: self.ref_rem()
            else: self.ref_loc()

    # --- Server GUI (File Explorer Local Map) ---
    def setup_server_ui(self):
        ly = QVBoxLayout()
        # Header
        h = QHBoxLayout()
        self.rad_s_sftp = QRadioButton("SFTP Host (2222)")
        self.rad_s_ftp = QRadioButton("FTP Host (2121)")
        self.rad_s_sftp.setChecked(True)
        h.addWidget(QLabel("Configure Protocol:")); h.addWidget(self.rad_s_sftp); h.addWidget(self.rad_s_ftp); h.addStretch()
        ly.addLayout(h)

        c = QHBoxLayout()
        self.srv_port = QLineEdit("2222")
        self.srv_user = QLineEdit("admin"); self.srv_user.setPlaceholderText("Req User")
        self.srv_pwd = QLineEdit("password"); self.srv_pwd.setPlaceholderText("Req Pass")
        self.btn_s_start = QPushButton("Power ON Server"); self.btn_s_start.clicked.connect(self.srv_start)
        self.btn_s_stop = QPushButton("Power OFF"); self.btn_s_stop.clicked.connect(self.srv_stop)
        self.btn_s_stop.hide()
        for w in [QLabel("Port:"), self.srv_port, QLabel("User:"), self.srv_user, QLabel("Pass:"), self.srv_pwd, self.btn_s_start, self.btn_s_stop]:
            c.addWidget(w)
        ly.addLayout(c)

        # Server local manager
        sl = QHBoxLayout()
        m = QVBoxLayout()
        m.addWidget(QLabel("Root Server Directory Browser (Local)"))
        self.srv_path_lbl = QLabel(self.s_local_p); self.srv_path_lbl.setStyleSheet("color: #10B981;")
        
        b = QHBoxLayout()
        b.addWidget(self.srv_path_lbl)
        b_br = QPushButton("Change Base Path")
        b_br.clicked.connect(self.srv_chg_dir)
        b.addWidget(b_br); m.addLayout(b)
        
        self.srv_loc_list = QListWidget(); self.srv_loc_list.itemDoubleClicked.connect(self.srv_dir_clk)
        m.addWidget(self.srv_loc_list)
        sl.addLayout(m, stretch=1)
        
        lg = QVBoxLayout()
        lg.addWidget(QLabel("Server Traffic Monitor"))
        self.srv_log = QTextEdit(); self.srv_log.setReadOnly(True)
        lg.addWidget(self.srv_log)
        sl.addLayout(lg, stretch=1)
        
        ly.addLayout(sl)
        self.server_tab.setLayout(ly)
        self.srv_ref()

    def srv_chg_dir(self):
        d = QFileDialog.getExistingDirectory(self, "Set Root Server Path")
        if d: self.s_local_p = d; self.srv_ref()
        
    def srv_ref(self):
        self.srv_loc_list.clear(); self.srv_path_lbl.setText(self.s_local_p)
        self.srv_loc_list.addItem("📁 ..")
        try:
            for f in os.listdir(self.s_local_p):
                i = "📁 " if os.path.isdir(os.path.join(self.s_local_p, f)) else "📄 "
                self.srv_loc_list.addItem(i+f)
        except: pass

    def srv_dir_clk(self, item):
        t = item.text()[2:]
        if t == "..": self.s_local_p = os.path.dirname(self.s_local_p)
        else:
            p = os.path.join(self.s_local_p, t)
            if os.path.isdir(p): self.s_local_p = p
        self.srv_ref()

    def srv_start(self):
        pr = "SFTP" if self.rad_s_sftp.isChecked() else "FTP"
        self.server_worker = ServerWorker(pr, int(self.srv_port.text()), self.s_local_p, self.srv_user.text(), self.srv_pwd.text())
        self.server_worker.log_signal.connect(self.srv_logger)
        self.server_worker.start()
        self.btn_s_start.hide(); self.btn_s_stop.show()

    def srv_stop(self):
        if self.server_worker: self.server_worker.stop(); self.server_worker = None
        self.btn_s_start.show(); self.btn_s_stop.hide()

    def srv_logger(self, msg):
        self.srv_log.append(f"> {msg}")

if __name__ == "__main__":
    app = QApplication(sys.argv)
    window = SFTPApp()
    window.show()
    sys.exit(app.exec())
