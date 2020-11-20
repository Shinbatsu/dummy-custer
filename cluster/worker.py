from multiprocessing.managers import SyncManager
import multiprocessing
import sys
import os
import time
import datetime
from socket import getfqdn
import queue as Queue

__all__ = ['WorkerNode']


def single_worker(envir_code, func_name, job_q, result_q, error_q, history_d, hostname):
    exec(envir_code, globals())

    while True:
        try:
            job_id, job_detail = job_q.get_nowait()
            history_d[job_id] = hostname
            result = {n: globals()[func_name](n) for n in job_detail}
            result_q.put((job_id, result))
        except Queue.Empty:
            return
        except Exception:
            exc_info = sys.exc_info()
            error_msg = f"Worker Node '{hostname}': " + "; ".join([repr(e) for e in exc_info])
            error_q.put(error_msg)
            return


def mp_apply(envir_code, func_name, job_q, result_q, error_q, history_d, hostname, nprocs):
    procs = [
        multiprocessing.Process(
            target=single_worker,
            args=(envir_code, func_name, job_q, result_q, error_q, history_d, hostname)
        )
        for _ in range(nprocs)
    ]
    for p in procs:
        p.start()
    for p in procs:
        p.join()


def heartbeat(worker_queue, hostname, nprocs, status):
    while True:
        if not worker_queue.empty():
            worker_queue.put((hostname, nprocs, os.getpid(), status.value))
        time.sleep(0.01)

class WorkerNode:
    def __init__(self, IP, PORT, AUTHKEY, nprocs, quiet=False):
        assert isinstance(AUTHKEY, (str, bytes)), "AUTHKEY must be string or bytes"
        assert isinstance(nprocs, int), "'nprocs' must be an integer"

        self.IP = IP
        self.PORT = PORT
        self.AUTHKEY = AUTHKEY.encode() if isinstance(AUTHKEY, str) else AUTHKEY
        self.quiet = quiet
        self.worker_hostname = getfqdn()
        self.connected = False
        self.working_status = multiprocessing.Value("i", 0)

        cores = multiprocessing.cpu_count()
        if nprocs < 1 or nprocs > cores:
            if not quiet:
                print(f"[WARNING] Adjusting nprocs from {nprocs} to {cores}")
            self.nprocs = cores
        else:
            self.nprocs = nprocs

    def connect(self):
        class ServerQueueManager(SyncManager):
            pass

        attrs = [
            'get_job_q', 'get_result_q', 'get_error_q',
            'get_envir', 'target_function', 'queue_of_worker_list',
            'dict_of_job_history'
        ]
        for attr in attrs:
            ServerQueueManager.register(attr)

        self.manager = ServerQueueManager(address=(self.IP, self.PORT), authkey=self.AUTHKEY)

        try:
            if not self.quiet:
                print(f'[{datetime.datetime.now()}] Connecting to {self.IP}:{self.PORT}')
            self.manager.connect()
            if not self.quiet:
                print(f'[{datetime.datetime.now()}] Connected to {self.IP}:{self.PORT}')
            self.connected = True

            self.job_q = self.manager.get_job_q()
            self.result_q = self.manager.get_result_q()
            self.error_q = self.manager.get_error_q()
            self.envir_to_use = self.manager.get_envir()
            self.target_func = self.manager.target_function()
            self.queue_of_worker_list = self.manager.queue_of_worker_list()
            self.dict_of_job_history = self.manager.dict_of_job_history()
        except Exception:
            sys.exit("[ERROR] Failed to connect to Master Node.")

    def join_cluster(self):
        self.connect()
        if not self.connected:
            return

        self.heartbeat_process = multiprocessing.Process(
            target=heartbeat,
            args=(self.queue_of_worker_list, self.worker_hostname, self.nprocs, self.working_status)
        )
        self.heartbeat_process.start()

        if not self.quiet:
            print(f'[{datetime.datetime.now()}] Listening to Master node {self.IP}:{self.PORT}')

        while True:
            try:
                if not self.job_q.empty() and self.error_q.empty():
                    if not self.quiet:
                        print(f"[{datetime.datetime.now()}] Working on tasks...")

                    try:
                        envir = self.envir_to_use.get(timeout=3)
                        self.envir_to_use.put(envir)
                        func_name = self.target_func.get(timeout=3)
                        self.target_func.put(func_name)
                    except Exception:
                        sys.exit("[ERROR] Failed to retrieve environment or task function.")

                    self.working_status.value = 1
                    mp_apply(envir, func_name, self.job_q, self.result_q, self.error_q, self.dict_of_job_history, self.worker_hostname, self.nprocs)
                    if not self.quiet:
                        print(f"[{datetime.datetime.now()}] Tasks finished.")
                    self.working_status.value = 0

            except EOFError:
                print(f"[{datetime.datetime.now()}] Lost connection with Master node.")
                sys.exit(1)
            time.sleep(0.1)