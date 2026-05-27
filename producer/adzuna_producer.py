#!/usr/bin/env python3
"""
Real-time Job Posting Producer using Adzuna API
"""

import json
import time
import requests
import os
import sys
from datetime import datetime
from loguru import logger
from dotenv import load_dotenv

# Add parent directory to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from kafka import KafkaProducer
from config.kafka_config import KAFKA_BOOTSTRAP_SERVERS, JOB_TOPIC, PRODUCER_CONFIG
from config.skills_database import extract_skills_from_text

load_dotenv()

class AdzunaJobProducer:
    def __init__(self):
        self.app_id = os.getenv('ADZUNA_APP_ID')
        self.api_key = os.getenv('ADZUNA_API_KEY')
        
        if not self.app_id or not self.api_key:
            raise ValueError("Missing Adzuna API credentials! Check .env file")
        
        self.producer = KafkaProducer(**PRODUCER_CONFIG)
        self.base_url = "http://api.adzuna.com/v1/api/jobs"
        self.countries = ['us', 'gb', 'in', 'ca']
        
        self.search_terms = [
            "software engineer",
            "data engineer", 
            "data scientist",
            "devops engineer",
            "machine learning engineer"
        ]
        
        logger.info(f"✅ Adzuna Producer initialized")
        logger.info(f"Tracking {len(self.search_terms)} job types in {len(self.countries)} countries")
    
    def fetch_jobs(self, search_term, country, page=1):
        """Fetch jobs from Adzuna API"""
        url = f"{self.base_url}/{country}/search/{page}"
        params = {
            'app_id': self.app_id,
            'app_key': self.api_key,
            'results_per_page': 20,
            'what': search_term,
            'sort_by': 'date'
        }
        
        try:
            response = requests.get(url, params=params, timeout=10)
            if response.status_code == 200:
                data = response.json()
                jobs = data.get('results', [])
                logger.info(f"Fetched {len(jobs)} jobs for '{search_term}' in {country}")
                return jobs
            else:
                logger.error(f"API Error: {response.status_code}")
                return []
        except Exception as e:
            logger.error(f"Error: {e}")
            return []
    
    def enrich_job(self, job, country):
        """Extract skills and enrich job data"""
        title = job.get('title', '')
        description = job.get('description', '')
        text = f"{title} {description}"
        
        skills = extract_skills_from_text(text)
        
        # Calculate seniority
        seniority = 'Entry'
        title_lower = title.lower()
        if 'senior' in title_lower or 'lead' in title_lower:
            seniority = 'Senior'
        elif 'mid' in title_lower or 'intermediate' in title_lower:
            seniority = 'Mid'
        
        return {
            'event_id': f"{job.get('id', '')}_{datetime.now().timestamp()}",
            'timestamp': datetime.now().isoformat(),
            'job_id': job.get('id', ''),
            'title': title,
            'skills': skills if skills else ['General'],
            'company': job.get('company', {}).get('display_name', 'Unknown'),
            'location': job.get('location', {}).get('display_name', 'Remote'),
            'country': country,
            'seniority': seniority,
            'source': 'adzuna'
        }
    
    def run(self):
        logger.info("🚀 Starting Adzuna Job Producer...")
        
        page = 1
        try:
            while True:
                for country in self.countries:
                    for search_term in self.search_terms:
                        jobs = self.fetch_jobs(search_term, country, page)
                        
                        for job in jobs:
                            enriched = self.enrich_job(job, country)
                            if enriched['skills']:
                                self.producer.send(JOB_TOPIC, value=enriched)
                                logger.debug(f"Sent: {enriched['job_id']} - {', '.join(enriched['skills'][:3])}")
                        
                        time.sleep(2)  # Rate limiting
                
                page = (page % 5) + 1
                logger.info("Cycle complete, continuing...")
                time.sleep(30)
                
        except KeyboardInterrupt:
            logger.info("Stopping producer...")
            self.producer.close()

if __name__ == "__main__":
    logger.remove()
    logger.add(sys.stdout, format="<green>{time:HH:mm:ss}</green> | <level>{level}</level> | <cyan>{message}</cyan>", level="INFO")
    
    producer = AdzunaJobProducer()
    producer.run()