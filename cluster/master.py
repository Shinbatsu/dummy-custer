from multiprocessing.managers import SyncManager, DictProxy
from queue import Queue as _Queue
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
