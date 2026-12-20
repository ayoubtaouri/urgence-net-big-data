import importlib.util
import json
import random
import unittest
from pathlib import Path
from datetime import datetime,timezone

ROOT=Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location('producer',ROOT/'data/producer.py')
producer=importlib.util.module_from_spec(spec)
spec.loader.exec_module(producer)


class ProducerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.facilities=[json.loads(x) for x in (ROOT/'data/facilities.json').read_text(encoding='utf-8').splitlines()]

    def test_original_batch_reproduced(self):
        actual=[json.loads(x) for x in (ROOT/'data/urgences_history.jsonl').read_text(encoding='utf-8').splitlines()]
        self.assertEqual(producer.generate(self.facilities,50000,42),actual)

    def test_streaming_visits_consistent(self):
        rng=random.Random(42)
        refs={f['facility_id']:f for f in self.facilities}
        for i in range(1000):
            events=list(producer.visit_events(self.facilities,rng,i,datetime(2026,12,13,tzinfo=timezone.utc),'test'))
            self.assertEqual([e['status'] for e in events[:3]],['ARRIVED','TRIAGED','CARE_STARTED'])
            times=[datetime.fromisoformat(e['event_time'].replace('Z','+00:00')) for e in events]
            self.assertEqual(times,sorted(times))
            self.assertEqual((times[2]-times[0]).total_seconds()/60,events[2]['wait_minutes'])
            if events[3]['status']=='TRANSFERRED':
                src,dst=refs[events[3]['facility_id']],refs[events[3]['transfer_to']]
                self.assertNotEqual(src['facility_id'],dst['facility_id'])
                self.assertTrue(src['hospital_group']==dst['hospital_group'] or dst['type']=='CHU')


if __name__=='__main__':
    unittest.main()
