import sys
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