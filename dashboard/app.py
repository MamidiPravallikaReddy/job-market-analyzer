from flask import Flask, render_template, jsonify, request
from flask_socketio import SocketIO, emit
from kafka import KafkaConsumer
import threading
import json
import time
from datetime import datetime
from collections import defaultdict
import os

app = Flask(__name__)
app.config['SECRET_KEY'] = 'job-market-secret'
socketio = SocketIO(app, cors_allowed_origins="*")

# Data storage for real Kafka data
skill_counts = defaultdict(int)
skill_companies = defaultdict(set)
company_counts = defaultdict(int)
country_demand = defaultdict(lambda: defaultdict(int))
salary_by_skill = defaultdict(list)
recent_jobs = []
message_history = []
total_jobs = 0
start_time = datetime.now()
kafka_connected = False

def consume_kafka_messages():
    """Consume real Kafka messages"""
    global total_jobs, kafka_connected
    
    print("🔄 Attempting to connect to Kafka...")
    
    try:
        consumer = KafkaConsumer(
            'job_postings',
            bootstrap_servers='localhost:9092',
            auto_offset_reset='latest',
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=1000
        )
        
        kafka_connected = True
        print("✅ Connected to Kafka! Streaming real data...")
        
        for message in consumer:
            data = message.value
            total_jobs += 1
            
            # Print received message (for debugging)
            print(f"📨 Received job #{total_jobs}: {data.get('title', 'No title')[:50]}...")
            
            # Process skills
            if 'skills' in data and data['skills']:
                for skill in data['skills']:
                    skill_counts[skill] += 1
                    if 'company' in data:
                        skill_companies[skill].add(data['company'])
            
            # Process companies
            if 'company' in data and data['company'] and data['company'] != 'Unknown':
                company_counts[data['company']] += 1
            
            # Process countries
            if 'country' in data and data['country'] and 'skills' in data:
                for skill in data['skills']:
                    country_demand[data['country']][skill] += 1
            
            # Process salary data
            if 'salary_min' in data and 'salary_max' in data and data['salary_max'] > 0:
                avg_salary = (data['salary_min'] + data['salary_max']) / 2
                if 'skills' in data and data['skills']:
                    for skill in data['skills'][:2]:
                        salary_by_skill[skill].append(avg_salary)
                        if len(salary_by_skill[skill]) > 50:
                            salary_by_skill[skill].pop(0)
            
            # Store recent jobs
            recent_jobs.insert(0, {
                'timestamp': datetime.now().isoformat(),
                'title': data.get('title', 'Job Posting')[:60],
                'skills': data.get('skills', [])[:5],
                'company': data.get('company', 'Unknown'),
                'location': data.get('location', 'Remote'),
                'country': data.get('country', '')
            })
            if len(recent_jobs) > 15:
                recent_jobs.pop()
                
    except Exception as e:
        print(f"❌ Kafka error: {e}")
        print("⚠️ Make sure Kafka is running and producer is sending data")
        kafka_connected = False

def get_trending_skills():
    """Get trending skills from real Kafka data"""
    if not skill_counts:
        return []
    
    sorted_skills = sorted(skill_counts.items(), key=lambda x: x[1], reverse=True)[:15]
    
    result = []
    for skill, count in sorted_skills:
        result.append({
            'rank': len(result) + 1,
            'skill': skill,
            'mentions': count,
            'companies': len(skill_companies.get(skill, set())),
            'trend': 'up'  # Will calculate real trend later
        })
    return result

def get_top_companies():
    """Get top companies from real Kafka data"""
    if not company_counts:
        return []
    
    sorted_companies = sorted(company_counts.items(), key=lambda x: x[1], reverse=True)[:10]
    return [{'name': c[0], 'jobs': c[1]} for c in sorted_companies]

def get_salary_insights():
    """Get salary insights from real Kafka data"""
    insights = []
    for skill, salaries in salary_by_skill.items():
        if len(salaries) >= 3:
            avg = sum(salaries) / len(salaries)
            insights.append({
                'skill': skill,
                'salary': round(avg),
                'samples': len(salaries)
            })
    return sorted(insights, key=lambda x: x['salary'], reverse=True)[:10]

def get_country_demand():
    """Get country demand from real Kafka data"""
    if not country_demand:
        return {}
    
    result = {}
    country_names = {
        'us': '🇺🇸 United States',
        'gb': '🇬🇧 United Kingdom', 
        'in': '🇮🇳 India',
        'ca': '🇨🇦 Canada',
        'au': '🇦🇺 Australia',
        'de': '🇩🇪 Germany'
    }
    
    for country, skills in country_demand.items():
        top_skills = sorted(skills.items(), key=lambda x: x[1], reverse=True)[:5]
        result[country] = {
            'name': country_names.get(country, country.upper()),
            'skills': [{'name': s[0], 'count': s[1]} for s in top_skills]
        }
    return result

def get_market_stats():
    """Get real-time market statistics"""
    runtime = (datetime.now() - start_time).total_seconds() / 60
    jobs_per_minute = total_jobs / max(runtime, 1)
    
    return {
        'total_jobs': total_jobs,
        'unique_skills': len(skill_counts),
        'unique_companies': len(company_counts),
        'active_countries': len(country_demand),
        'jobs_per_minute': round(jobs_per_minute, 1),
        'kafka_connected': kafka_connected,
        'runtime_minutes': round(runtime, 1)
    }

def get_recent_activity():
    """Get recent job activity"""
    return recent_jobs[:10]

def emit_updates():
    """Send real-time updates to clients"""
    while True:
        data = {
            'trending': get_trending_skills(),
            'companies': get_top_companies(),
            'salaries': get_salary_insights(),
            'countries': get_country_demand(),
            'stats': get_market_stats(),
            'recent': get_recent_activity(),
            'timestamp': datetime.now().isoformat()
        }
        socketio.emit('dashboard_update', data)
        time.sleep(3)

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/stats')
def api_stats():
    return jsonify(get_market_stats())

@app.route('/api/trends')
def api_trends():
    return jsonify(get_trending_skills())

@app.route('/api/status')
def api_status():
    return jsonify({
        'kafka_connected': kafka_connected,
        'total_messages': total_jobs,
        'unique_skills': len(skill_counts)
    })

@socketio.on('connect')
def handle_connect():
    print('✅ Client connected to dashboard')
    emit('connected', {
        'message': 'Connected to Real-Time Dashboard',
        'kafka_connected': kafka_connected,
        'total_jobs': total_jobs
    })

if __name__ == '__main__':
    # Start Kafka consumer thread
    consumer_thread = threading.Thread(target=consume_kafka_messages, daemon=True)
    consumer_thread.start()
    
    # Start update emitter thread
    update_thread = threading.Thread(target=emit_updates, daemon=True)
    update_thread.start()
    
    print("=" * 60)
    print("🚀 REAL-TIME JOB MARKET DASHBOARD")
    print("=" * 60)
    print("📡 Waiting for Kafka data...")
    print("   Make sure producer is running: python producer/simple_producer.py")
    print("🌐 Dashboard: http://localhost:5000")
    print("=" * 60)
    
    socketio.run(app, host='0.0.0.0', port=5000, debug=False, allow_unsafe_werkzeug=True)