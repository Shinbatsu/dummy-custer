import time
from itertools import count

def example_factorize_naive(n):
    if n < 2:
        return []
    factors = []
    p = 2
    while True:
        if n == 1:
            return factors
        if n % p == 0:
            factors.append(p)
            n //= p
        elif p * p > n:
            factors.append(n)
            return factors
        else:
            p = p + 1 if p == 2 else p + 2

def make_nums(N):
    start = 999_999_999_999
    return [start + 2*i for i in range(N + 1)]

N = 20_000
big_ints = make_nums(N)

t_start = time.time()
result = list(map(example_factorize_naive, big_ints))
t_end = time.time()

print(f"[Single-Node Serial Computing (Single Core)] Lapse: {t_end - t_start:.3f} seconds")
