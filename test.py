import paramiko
import threading
import time
from app import SFTPServer, LocalSFTPServerInterface, ServerWorker

# Start server
server_worker = ServerWorker(2222, "C:\\", "admin", "admin")
server_worker.start()

time.sleep(2) # Give it time to generate key and start listening

try:
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    client.connect('127.0.0.1', port=2222, username='admin', password='admin', timeout=5)
    sftp = client.open_sftp()
    print("SUCCESS: Connected to server and opened SFTP!")
    print("Files:", sftp.listdir("/"))
    sftp.close()
    client.close()
except Exception as e:
    print("ERROR:", e)

server_worker.stop()
