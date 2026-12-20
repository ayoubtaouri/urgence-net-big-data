#!/usr/bin/env python3
"""Générateur synthétique UrgenceNet : historique et publication Kafka.

Le mode file conserve le jeu batch d'origine. Le mode kafka simule une horloge
accélérable et planifie les livraisons, y compris les retards et copies exactes.
"""
import argparse
import json
import random
import heapq
import time
import uuid
import signal
from datetime import datetime, timedelta, timezone
from pathlib import Path


def generate(facilities, n, seed):
    if n < 4:
        raise ValueError('n doit être au moins égal à 4')
    rng = random.Random(seed)
    events = []
    start = datetime(2026, 11, 15, tzinfo=timezone.utc)
    # Quatre états par passage complet, puis environ 2 % de doublons.
    visits = max(1, int(n * 0.98) // 4)
    for i in range(visits):
        f = rng.choice(facilities)
        priority = rng.choices([1, 2, 3, 4, 5], [5, 15, 35, 30, 15])[0]
        triage_minutes = rng.randint(1, 5)
        wait = rng.randint(triage_minutes, [12, 25, 60, 100, 150][priority - 1])
        arrived = start + timedelta(seconds=rng.randint(0, 7 * 86400))
        care = arrived + timedelta(minutes=wait)
        terminal = care + timedelta(minutes=rng.randint(10, 180))
        transfer = rng.random() < 0.15
        candidates = [x for x in facilities if x['facility_id'] != f['facility_id']
                      and (x['hospital_group'] == f['hospital_group'] or x['type'] == 'CHU')]
        destination = rng.choice(candidates)['facility_id'] if transfer else None
        base = dict(visit_id=f'V-{i + 1:07d}', patient_id=f'P-{rng.randint(1, 9000):05d}',
                    facility_id=f['facility_id'], city=f['city'],
                    department=rng.choice(['Traumatologie', 'Cardiologie', 'Pédiatrie', 'Médecine générale']))
        states = [('ARRIVED', arrived), ('TRIAGED', arrived + timedelta(minutes=triage_minutes)),
                  ('CARE_STARTED', care), ('TRANSFERRED' if transfer else 'DISCHARGED', terminal)]
        for status, timestamp in states:
            events.append(dict(base, status=status,
                               priority=None if status == 'ARRIVED' else priority,
                               wait_minutes=wait if status == 'CARE_STARTED' else None,
                               desk_id=f'T-{f["city"][:3].upper()}-{rng.randint(1, 5):02d}' if status == 'TRIAGED' else None,
                               transfer_to=destination if status == 'TRANSFERRED' else None,
                               event_time=timestamp.isoformat().replace('+00:00', 'Z')))
    originals = list(events)
    for _ in range(n - len(events)):
        events.append(dict(rng.choice(originals)))
    delayed_indices = set(rng.sample(range(n), round(n * 0.05)))
    deliveries = []
    for i, event in enumerate(events):
        timestamp = datetime.fromisoformat(event['event_time'].replace('Z', '+00:00'))
        delay = rng.randint(1, 900) if i in delayed_indices else 0
        deliveries.append((timestamp + timedelta(seconds=delay), i, event))
    deliveries.sort(key=lambda x: (x[0], x[1]))
    return [x[2] for x in deliveries]


def main():
    root = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=['file', 'kafka'], default='file')
    parser.add_argument('--bootstrap-servers', default='localhost:9092')
    parser.add_argument('--topic', default='urgences')
    parser.add_argument('--rate', type=float, default=20, help='Débit cible moyen après montée en charge')
    parser.add_argument('--speed', type=float, default=1, help='1 = temps réel ; 60 = une minute métier par seconde')
    parser.add_argument('--duration', type=float, default=0, help='Durée réelle en secondes ; 0 = sans limite')
    parser.add_argument('--run-id', default=None)
    parser.add_argument('--clock-file', type=Path, default=None,
                        help='Horloge persistée pour enchaîner les démos accélérées sans reculer event_time')
    parser.add_argument('--n', type=int, default=50000, help="Nombre total de lignes, doublons inclus")
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--facilities', type=Path, default=root / 'facilities.json')
    parser.add_argument('--output', type=Path, default=root / 'urgences_history.jsonl')
    args = parser.parse_args()
    facilities = [json.loads(line) for line in args.facilities.read_text(encoding='utf-8').splitlines() if line.strip()]
    if len(facilities) != 40 or len({f['facility_id'] for f in facilities}) != 40:
        parser.error('Le référentiel doit contenir 40 établissements distincts')
    if args.n < 4:
        parser.error('--n doit être au moins égal à 4')
    if args.rate <= 0 or args.speed <= 0 or args.duration < 0:
        parser.error('rate et speed doivent être positifs, duration >= 0')
    if args.mode == 'kafka':
        publish(args, facilities)
        return
    events = generate(facilities, args.n, args.seed)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('w', encoding='utf-8') as stream:
        for event in events:
            stream.write(json.dumps(event, ensure_ascii=False) + '\n')
    unique = len({(e['visit_id'], e['status']) for e in events})
    print(f'Fichier : {args.output}')
    print(f'Événements : {len(events)} | Passages : {unique // 4} | Doublons : {len(events) - unique}')


def visit_events(facilities, rng, number, arrived, run_id):
    f = rng.choice(facilities)
    priority = rng.choices([1, 2, 3, 4, 5], [5, 15, 35, 30, 15])[0]
    triage = rng.randint(1, 5)
    wait = rng.randint(triage, [12, 25, 60, 100, 150][priority - 1])
    care = arrived + timedelta(minutes=wait)
    terminal = care + timedelta(minutes=rng.randint(10, 180))
    transfer = rng.random() < .15
    candidates = [x for x in facilities if x['facility_id'] != f['facility_id']
                  and (x['hospital_group'] == f['hospital_group'] or x['type'] == 'CHU')]
    target = rng.choice(candidates)['facility_id'] if transfer else None
    base = dict(visit_id=f'V-{run_id}-{number:07d}', patient_id=f'P-{rng.randint(1, 9000):05d}',
                facility_id=f['facility_id'], city=f['city'],
                department=rng.choice(['Traumatologie', 'Cardiologie', 'Pédiatrie', 'Médecine générale']))
    for status, stamp in [('ARRIVED', arrived), ('TRIAGED', arrived + timedelta(minutes=triage)),
                          ('CARE_STARTED', care), ('TRANSFERRED' if transfer else 'DISCHARGED', terminal)]:
        yield dict(base, status=status, priority=None if status == 'ARRIVED' else priority,
                   wait_minutes=wait if status == 'CARE_STARTED' else None,
                   desk_id=f'T-{f["city"][:3].upper()}-{rng.randint(1,5):02d}' if status == 'TRIAGED' else None,
                   transfer_to=target if status == 'TRANSFERRED' else None,
                   event_time=stamp.isoformat().replace('+00:00', 'Z'))


def publish(args, facilities):
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers=args.bootstrap_servers, acks='all', retries=10,
                             max_in_flight_requests_per_connection=1,
                             key_serializer=lambda x: x.encode(),
                             value_serializer=lambda x: json.dumps(x, ensure_ascii=False).encode())
    rng = random.Random(args.seed)
    run_id = args.run_id or uuid.uuid4().hex[:8]
    epoch = datetime.now(timezone.utc)
    if args.clock_file and args.clock_file.exists():
        last=json.loads(args.clock_file.read_text(encoding='utf-8'))['max_event_time']
        epoch=max(epoch,datetime.fromisoformat(last)+timedelta(minutes=20))
    max_event_time=epoch
    def interrupted(signum,frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM,interrupted)
    clock = time.monotonic()
    next_arrival = 0.0
    queue, sequence, visits, sent = [], 0, 0, 0
    print(json.dumps(dict(kind='producer_start', run_id=run_id, rate=args.rate, speed=args.speed,
                          started_at=epoch.isoformat())), flush=True)
    try:
        while not args.duration or time.monotonic() - clock < args.duration:
            virtual_seconds = (time.monotonic() - clock) * args.speed
            while next_arrival <= virtual_seconds:
                visits += 1
                arrived = epoch + timedelta(seconds=next_arrival)
                for event in visit_events(facilities, rng, visits, arrived, run_id):
                    due = (datetime.fromisoformat(event['event_time'].replace('Z', '+00:00')) - epoch).total_seconds()
                    delay = rng.randint(1, 900) if rng.random() < .05 else 0
                    sequence += 1
                    heapq.heappush(queue, (due + delay, sequence, event, delay))
                    if rng.random() < .02:
                        sequence += 1
                        heapq.heappush(queue, (due + delay + rng.random(), sequence, dict(event), delay))
                next_arrival += 4 * args.speed / args.rate
            while queue and queue[0][0] <= virtual_seconds:
                _, _, event, delay = heapq.heappop(queue)
                metadata = producer.send(args.topic, key=event['visit_id'], value=event).get(timeout=30)
                max_event_time=max(max_event_time,datetime.fromisoformat(event['event_time'].replace('Z','+00:00')))
                sent += 1
                if delay >= 600 or sent % 100 == 0:
                    print(json.dumps(dict(kind='delivery', sent=sent, visit_id=event['visit_id'],
                                          event_time=event['event_time'], delay_seconds=delay,
                                          partition=metadata.partition, offset=metadata.offset)), flush=True)
            time.sleep(.02)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(timeout=30)
        producer.close()
        if args.clock_file:
            args.clock_file.parent.mkdir(parents=True,exist_ok=True)
            args.clock_file.write_text(json.dumps(dict(max_event_time=max_event_time.isoformat())),encoding='utf-8')
        print(json.dumps(dict(kind='producer_stop', sent=sent, scheduled_not_sent=len(queue))), flush=True)


if __name__ == '__main__':
    main()
