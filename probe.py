"""Time one streamed pass over an adsb.lol globe_history day. Reads the tar on stdin, keeps nothing."""
import gzip, json, os, resource, sys, tarfile, threading, time
from multiprocessing import Pool


def work(batch):
    pts = det = 0
    for b in batch:
        tr = json.loads(gzip.decompress(b))["trace"]
        pts += len(tr)
        det += sum(1 for p in tr if p[8])
    return len(batch), pts, det


def batches(gate):
    tf = tarfile.open(fileobj=sys.stdin.buffer, mode="r|")
    cur = []
    for m in tf:
        if m.isfile() and "/traces/" in m.name:
            cur.append(tf.extractfile(m).read())
            if len(cur) == 128:
                gate.acquire(); yield cur; cur = []
    if cur:
        gate.acquire(); yield cur


if __name__ == "__main__":
    n = os.cpu_count()
    gate = threading.BoundedSemaphore(n * 4)
    t = time.time(); files = pts = det = 0
    with Pool(n) as pool:
        for f, p, d in pool.imap_unordered(work, batches(gate)):
            gate.release(); files += f; pts += p; det += d
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss + resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    print("cpus %d  files %d  points %d  detail %d  wall %.0fs  peak rss %.0f MB" % (n, files, pts, det, time.time() - t, rss / 1024))
