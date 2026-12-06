"""交易进程持有的系统文件锁：同一模式、同一币种只能有一个执行者。"""
from contextlib import contextmanager
import os

from common import BASE_DIR, ConfigError, safe_sym


@contextmanager
def trading_lock(mode, symbol, directory=None):
    directory = directory or os.path.join(BASE_DIR, "data", "control")
    if mode not in ("demo", "live") or not safe_sym(symbol):
        raise ConfigError("交易模式或币种无效")
    os.makedirs(directory, exist_ok=True)
    path = os.path.join(directory, f"trade_{mode}_{safe_sym(symbol)}.lock")
    fd = os.open(path, os.O_CREAT | os.O_RDWR | getattr(os, "O_CLOEXEC", 0), 0o600)
    with os.fdopen(fd, "r+b", buffering=0) as lock:
        try:
            if os.name == "nt":
                import msvcrt
                if os.fstat(lock.fileno()).st_size == 0:
                    lock.write(b"\0")
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            raise ConfigError(f"{mode} {safe_sym(symbol)} 已有交易进程，拒绝重复启动") from e
        try:
            yield
        finally:
            if os.name == "nt":
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(lock, fcntl.LOCK_UN)
            # 不删除锁文件：删除会让另一个进程锁住不同的 inode。
