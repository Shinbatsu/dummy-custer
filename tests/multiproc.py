import time
from concurrent.futures import ProcessPoolExecutor
from typing import List

def factorize(n: int) -> List[int]:
    """Naive factorization with small optimization for even numbers."""

    if n < 2:
        return []
    factors = []
    while n % 2 == 0:
        factors.append(2)
        n //= 2
    p = 3
    while n > 1:
        if n % p == 0:
            factors.append(p)
            n //= p
        elif p * p > n:
            factors.append(n)
            break
        else:
            p += 2
    return factors

def make_nums(N: int) -> List[int]:
    start = 999_999_999_999
    return [start + 2*i for i in range(N + 1)]

def main():
    N = 20_000
    big_ints = make_nums(N)

    t_start = time.time()
    with ProcessPoolExecutor(max_workers=4) as executor:
        _ = list(executor.map(factorize, big_ints))
    t_end = time.time()

    print(f"[Node Parallel Comput Lapse: {t_end - t_start:.3f} seconds]")

if __name__ == "__main__":
    main()
