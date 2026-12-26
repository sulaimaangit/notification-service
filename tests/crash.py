"""Kills something while events are being handled, then counts the emails.

Usage: python tests/crash.py <app|mail|kafka>    needs the stack to be running
  app    kill -9 on the service, twice
  mail   kill -9 on the mail server, back after 20 seconds
  kafka  kill -9 on Kafka, back after 5 seconds

Passes if every event got its email. It fails if nothing was waiting at the moment of the
kill, because then the kill proved nothing. Duplicates are counted and reported.
"""
import collections
import concurrent.futures
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

APP, MAIL = "http://127.0.0.1:8091", "http://127.0.0.1:8026"
EVENTS, USERS, THREADS = 1000, 50, 20   # many users, so that all partitions get work


def call(method, url, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Content-Type": "application/json"}, method=method)
    with urllib.request.urlopen(request, timeout=10) as answer:
        return json.load(answer)


def compose(*arguments):
    return subprocess.run(["docker", "compose", *arguments], check=True, capture_output=True, text=True).stdout


def counts(run):
    row = compose("exec", "-T", "db", "psql", "-U", "notify", "-At", "-F", " ", "-c",
                  "select count(*) filter (where status = 'SENT'), count(*) filter (where status = 'PENDING'), "
                  "count(*) filter (where status = 'FAILED'), count(*), "
                  "count(*) filter (where attempts > 1), coalesce(max(attempts), 0) "
                  f"from notifications where user_id like '{run}-%'")
    return collections.namedtuple("Counts", "sent pending failed total retried attempts")(*map(int, row.split()))


def wait_for(run, condition, seconds):
    start = time.time()
    while not condition(now := counts(run)):
        if time.time() - start > seconds:
            raise SystemExit(f"FAILED: still {now} after {seconds} s")
        time.sleep(0.2)
    return now


def send(run, number):
    """Does what a careful sender does: the same eventId again until there is an answer."""
    event = {"eventId": f"{run}-{number}", "userId": f"{run}-{number % USERS}", "type": "order-shipped",
             "data": {"orderId": f"{run}-{number}", "name": "Asha", "carrier": "DTDC"}}
    tries = 0
    while True:
        tries += 1
        try:
            call("POST", f"{APP}/api/events", event)
            time.sleep(0.1)   # spreads the events over several seconds
            return tries
        except urllib.error.HTTPError:
            raise
        except OSError:
            time.sleep(0.5)


def create_users(run):
    for number in range(USERS):
        call("PUT", f"{APP}/api/users/{run}-{number}", {"email": f"{run}-{number}@example.com", "mutedTypes": []})


def cause_trouble(what, run):
    """Returns how many notifications were waiting when it struck."""
    waiting = wait_for(run, lambda now: now.sent >= 100, 60).pending
    if what == "app":
        compose("kill", "app")
        compose("up", "-d", "--wait", "app")
        waiting += wait_for(run, lambda now: now.sent >= 500, 120).pending
        compose("kill", "app")
        compose("up", "-d", "--wait", "app")
    else:
        container = {"mail": "mailpit", "kafka": "kafka"}[what]
        compose("kill", container)
        time.sleep({"mail": 20, "kafka": 5}[what])
        compose("start", container)
    return waiting


def main(what):
    # Consumers from an earlier crash may still hold partitions. Wait until every one works.
    warm_up = "w" + uuid.uuid4().hex[:8]
    create_users(warm_up)
    for number in range(USERS):
        send(warm_up, number)
    wait_for(warm_up, lambda now: now.sent == USERS, 120)

    run = "c" + uuid.uuid4().hex[:8]
    create_users(run)
    start = time.time()
    with concurrent.futures.ThreadPoolExecutor(THREADS + 1) as pool:
        trouble = pool.submit(cause_trouble, what, run)
        tries = list(pool.map(lambda number: send(run, number), range(EVENTS)))
        waiting = trouble.result()
    end = wait_for(run, lambda now: now.pending == 0, 300)
    seconds = time.time() - start

    emails, first = [], 0
    while page := call("GET", f"{MAIL}/api/v1/search?query=subject:{run}&limit=500&start={first}")["messages"]:
        emails += [message["Subject"] for message in page]
        first += len(page)
    different = len(set(emails))

    hit = waiting > 0 and (what != "mail" or end.retried > 0)
    passed = hit and end.sent == end.total == different == EVENTS
    print(f"RESULT kill={what} events={EVENTS} waiting_at_kill={waiting} repeated_by_sender={sum(tries) - EVENTS} "
          f"sent={end.sent} failed={end.failed} emails={len(emails)} duplicates={len(emails) - different} "
          f"needed_retry={end.retried} max_attempts={end.attempts} seconds={seconds:.0f} "
          f"{'PASSED' if passed else 'FAILED'}")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
