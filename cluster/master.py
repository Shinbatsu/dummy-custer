import time
import random
import string
from functools import partial
from socket import getfqdn
from multiprocessing import Process, cpu_count
from multiprocessing.managers import SyncManager, DictProxy
from queue import Queue as _Queue
import datetime
import os
import signal

from cluster import WorkerNode
__all__ = ['MasterNode', 'Queue', 'get_fun', 'clear_queue', 'start_worker_in_background']


class Queue(_Queue):
    def __getstate__(self):
        return self.maxsize, list(self.queue), self.unfinished_tasks

    def __setstate__(self, state):
        self.__init__()
        self.maxsize, items, self.unfinished_tasks = state
        for item in items:
            self.put(item)


def get_fun(func):
    return func


class JobQueueManager(SyncManager):
    pass


def clear_queue(q):
    while not q.empty():
        try:
            q.get_nowait()
        except Exception:
            break


def start_worker_in_background(host, port, authkey, nprocs, quiet=False):
    worker = WorkerNode(host, port, authkey, nprocs, quiet)
    worker.join_cluster()


class MasterNode:
    def __init__(self, host='127.0.0.1', port=8888, authkey=None, chunksize=50):
        assert isinstance(authkey, (str, bytes)) or authkey is None, \
            "authkey must be str, bytes, or None (random key generated if None)."
        if isinstance(authkey, str):
            authkey = authkey.encode()

        self.host = host
        self.port = port
        self.authkey = authkey or ''.join(random.choices(string.ascii_uppercase, k=6)).encode()
        self.chunksize = chunksize

        self.server_status = 'off'
        self.as_worker = False
        self.target_fun = None
        self.master_fqdn = getfqdn()
        self.pid_as_worker_on_master = None

        self.job_q = Queue()
        self.result_q = Queue()
        self.error_q = Queue()
        self.get_envir = Queue()
        self.target_function = Queue()
        self.raw_queue_of_worker_list = Queue()
        self.raw_dict_of_job_history = dict()

    def _register_queues(self):
        """Register all queues and dicts with JobQueueManager."""
        items = {
            'get_job_q': self.job_q,
            'get_result_q': self.result_q,
            'get_error_q': self.error_q,
            'get_envir': self.get_envir,
            'target_function': self.target_function,
            'queue_of_worker_list': self.raw_queue_of_worker_list,
            'dict_of_job_history': (self.raw_dict_of_job_history, DictProxy)
        }
        for name, value in items.items():
            if isinstance(value, tuple):
                JobQueueManager.register(name, callable=partial(get_fun, value[0]), proxytype=value[1])
            else:
                JobQueueManager.register(name, callable=partial(get_fun, value))

    def join_as_worker(self):
        if self.as_worker:
            print("[WARNING] Node already joined as a worker.")
            return

        self.process_as_worker = Process(
            target=start_worker_in_background,
            args=(self.host, self.port, self.authkey, cpu_count(), True)
        )
        self.process_as_worker.start()

        while not any(w[0] == self.master_fqdn for w in self.list_workers()):
            time.sleep(0.1)

        self.pid_as_worker_on_master = next(
            (w[2] for w in self.list_workers() if w[0] == self.master_fqdn),
            None
        )
        self.as_worker = True
        print(f"[INFO] Node joined cluster as Worker (CPU count: {cpu_count()}, PID: {self.process_as_worker.pid}).")

    def start_master_server(self, join_as_worker=True):
        self._register_queues()
        self.manager = JobQueueManager(address=(self.host, self.port), authkey=self.authkey)
        self.manager.start()

        self.server_status = 'on'
        print(f"[{datetime.datetime.now()}] Master Node started at {self.host}:{self.port} "
              f"with authkey `{self.authkey.decode()}`.")
        self.shared_job_q = self.manager.get_job_q()
        self.shared_result_q = self.manager.get_result_q()
        self.shared_error_q = self.manager.get_error_q()
        self.share_envir = self.manager.get_envir()
        self.share_target_fun = self.manager.target_function()
        self.queue_of_worker_list = self.manager.queue_of_worker_list()
        self.dict_of_job_history = self.manager.dict_of_job_history()

        if join_as_worker:
            self.join_as_worker()

    def stop_as_worker(self):
        """Stop the master node acting as a worker node."""
        try:
            if getattr(self, 'pid_as_worker_on_master', None):
                os.kill(self.pid_as_worker_on_master, signal.SIGTERM)
                self.pid_as_worker_on_master = None

            if hasattr(self, 'process_as_worker'):
                self.process_as_worker.terminate()

        except AttributeError:
            print("[WARNING] The master node has not started as a worker yet.")
        finally:
            self.as_worker = False
            print("[INFO] The master node has stopped working as a worker node.")

    def list_workers(self):
        """Return a list of connected worker nodes."""
        self.queue_of_worker_list.put(".")
        time.sleep(0.3)
        
        workers = []
        while not self.queue_of_worker_list.empty():
            workers.append(self.queue_of_worker_list.get())

        return list({w for w in workers if w != "."})

    def load_envir(self, source, from_file=True):
        """Load environment statements from a file or a string."""
        if from_file:
            with open(source, 'r') as f:
                self.envir_statements = f.read()
        else:
            self.envir_statements = source

    def register_target_function(self, fun_name):
        """Register the function name to execute on workers."""
        self.target_fun = fun_name

    def load_args(self, args):
        """Load arguments to share with workers. Args should be a list."""
        self.args_to_share_to_workers = args