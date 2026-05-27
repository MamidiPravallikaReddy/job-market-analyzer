import json
import time
import requests
import os
from datetime import datetime

print("=" * 60)
print("Job Market Producer Starting...")
print("=" * 60)

# Adzuna credentials
APP_ID = 'c13ac843'
API_KEY = '28ebda353fdf0ad7ba4e9414371d1558'
KAFKA_SERVER = 'localhost:9092'
TOPIC = 'job_postings'

print(f"Adzuna APP ID: {APP_ID}")
print(f"Kafka Server: {KAFKA_SERVER}")
print(f"Kafka Topic: {TOPIC}")

# Try to import Kafka
try:
    from kafka import KafkaProducer
    print("✅ Kafka library loaded")
except ImportError as e:
    print(f"❌ Kafka library error: {e}")
    print("Run: pip install kafka-python")
    exit(1)

# Connect to Kafka
try:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_SERVER,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    print("✅ Connected to Kafka")
except Exception as e:
    print(f"❌ Kafka connection failed: {e}")
    print("Make sure Kafka is running: docker ps | findstr kafka")
    exit(1)

# Skills dictionary
SKILLS = {
    'Python': ['python', 'django', 'flask', 'pandas'],
    'Java': ['java', 'spring', 'maven'],
    'SQL': ['sql', 'postgresql', 'mysql'],
    'AWS': ['aws', 'ec2', 's3', 'lambda'],
    'Docker': ['docker', 'container'],
    'Kubernetes': ['kubernetes', 'k8s'],
    'Spark': ['spark', 'pyspark'],
    'Kafka': ['kafka', 'streaming'],
    'JavaScript': ['javascript', 'react', 'node'],
    'TypeScript': ['typescript', 'ts'],
}

def extract_skills(text):
    """Extract skills from text"""
    text = text.lower()
    found = []
    for skill, keywords in SKILLS.items():
        for keyword in keywords:
            if keyword in text:
                found.append(skill)
                break
    return found

# Search configuration
countries = ['us', 'gb', 'in', 'ca']
job_titles = ['software engineer', 'data engineer', 'devops engineer']

print(f"✅ Searching {len(job_titles)} job types in {len(countries)} countries")
print("\n🚀 Starting to fetch jobs...\n")

page = 1
total_sent = 0

try:
    while True:
        for country in countries:
            for job_title in job_titles:
                url = f"http://api.adzuna.com/v1/api/jobs/{country}/search/{page}"
                params = {
                    'app_id': APP_ID,
                    'app_key': API_KEY,
                    'results_per_page': 5,
                    'what': job_title,
                    'sort_by': 'date'
                }
                
                try:
                    print(f"Fetching: {job_title} in {country.upper()}...", end=" ")
                    response = requests.get(url, params=params, timeout=10)
                    
                    if response.status_code == 200:
                        data = response.json()
                        jobs = data.get('results', [])
                        print(f"found {len(jobs)} jobs")
                        
                        for job in jobs:
                            title = job.get('title', '')
                            description = job.get('description', '')
                            skills = extract_skills(f"{title} {description}")
                            
                            if skills:
                                message = {
                                    'timestamp': datetime.now().isoformat(),
                                    'job_id': job.get('id', ''),
                                    'title': title[:80],
                                    'skills': skills,
                                    'company': job.get('company', {}).get('display_name', 'Unknown'),
                                    'country': country,
                                    'source': 'adzuna'
                                }
                                
                                producer.send(TOPIC, value=message)
                                total_sent += 1
                                print(f"  ✅ Sent: {', '.join(skills[:3])} (Total: {total_sent})")
                    else:
                        print(f"❌ HTTP {response.status_code}")
                        
                except Exception as e:
                    print(f"❌ Error: {e}")
                
                time.sleep(1)
        
        page = (page % 3) + 1
        print(f"\n{'='*50}")
        print(f"Cycle complete. Total sent: {total_sent}")
        print(f"{'='*50}\n")
        time.sleep(10)
        
except KeyboardInterrupt:
    print(f"\n\n✅ Stopped. Total jobs sent: {total_sent}")
    producer.close()
    print("✅ Producer closed")
