from kafka import KafkaProducer
import json
import time
import random

skills_list = ['Python', 'Java', 'SQL', 'AWS', 'Docker', 'Kubernetes', 'React', 'TypeScript', 'Go', 'Spark']
companies = ['Google', 'Microsoft', 'Amazon', 'Meta', 'Netflix', 'Apple', 'Spotify']
countries = ['us', 'gb', 'in', 'ca']

print("=" * 50)
print("Kafka Test Producer")
print("=" * 50)

try:
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    print("✅ Connected to Kafka")
except Exception as e:
    print(f"❌ Kafka connection failed: {e}")
    exit(1)

count = 0
try:
    while True:
        count += 1
        num_skills = random.randint(3, 6)
        skills = random.sample(skills_list, num_skills)
        
        message = {
            'event_id': f'test_{count}',
            'timestamp': time.time(),
            'job_id': f'JOB_{count}',
            'title': f"{random.choice(['Senior', 'Lead', 'Junior'])} {random.choice(['Software', 'Data', 'DevOps'])} Engineer",
            'skills': skills,
            'company': random.choice(companies),
            'country': random.choice(countries),
            'salary_min': random.randint(80000, 120000),
            'salary_max': random.randint(120000, 180000)
        }
        
        producer.send('job_postings', value=message)
        print(f"✅ Sent #{count}: {', '.join(skills[:3])}")
        time.sleep(3)
        
except KeyboardInterrupt:
    print(f"\n⏹️ Stopped. Total sent: {count}")
    producer.close()
