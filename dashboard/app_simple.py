from flask import Flask, render_template, jsonify, request
from flask_socketio import SocketIO, emit
from kafka import KafkaConsumer
import threading
import json
import time
from datetime import datetime
from collections import defaultdict
import random
import os

app = Flask(__name__)
app.config['SECRET_KEY'] = 'job-market-secret'
socketio = SocketIO(app, cors_allowed_origins="*")

# Data storage
skill_counts = defaultdict(int)
skill_companies = defaultdict(set)
company_counts = defaultdict(int)
country_demand = defaultdict(lambda: defaultdict(int))
salary_by_skill = defaultdict(list)
recent_jobs = []
skill_history = []

# Statistics
total_jobs = 0
start_time = datetime.now()
use_kafka = False

# Try to connect to Kafka
try:
    consumer = KafkaConsumer(
        'job_postings',
        bootstrap_servers='localhost:9092',
        auto_offset_reset='latest',
        enable_auto_commit=True,
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        consumer_timeout_ms=1000
    )
    use_kafka = True
    print("✅ Connected to Kafka - using REAL data")
except Exception as e:
    print(f"⚠️ Kafka not available: {e}")
    print("📊 Using MOCK data for demonstration")
    use_kafka = False

def consume_kafka_messages():
    """Background thread to consume Kafka messages"""
    global total_jobs, use_kafka
    
    if not use_kafka:
        # Generate mock data
        while True:
            generate_mock_data()
            time.sleep(2)
        return
    
    try:
        for msg in consumer:
            data = msg.value
            total_jobs += 1
            
            # Process skills
            if 'skills' in data:
                for skill in data['skills']:
                    skill_counts[skill] += 1
                    if 'company' in data:
                        skill_companies[skill].add(data['company'])
            
            # Process companies
            if 'company' in data and data['company'] != 'Unknown':
                company_counts[data['company']] += 1
            
            # Process countries
            if 'country' in data and 'skills' in data:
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
                'title': data.get('title', '')[:60],
                'skills': data.get('skills', [])[:4],
                'company': data.get('company', 'Unknown'),
                'location': data.get('location', 'Remote')
            })
            if len(recent_jobs) > 15:
                recent_jobs.pop()
            
            # Store skill history for trends
            if 'skills' in data:
                for skill in data['skills']:
                    skill_history.append({
                        'skill': skill,
                        'timestamp': datetime.now().timestamp()
                    })
                    if len(skill_history) > 500:
                        skill_history.pop(0)
                    
    except Exception as e:
        print(f"Kafka error: {e}")

def generate_mock_data():
    """Generate realistic mock data when Kafka is not available"""
    global total_jobs
    
    mock_skills = ['Python', 'TypeScript', 'SQL', 'Java', 'AWS', 'Docker', 'Kubernetes', 'React', 'Node.js', 'Go']
    mock_companies = ['Google', 'Microsoft', 'Amazon', 'Meta', 'Netflix', 'Apple', 'Spotify', 'Airbnb', 'Uber', 'Stripe']
    mock_countries = ['us', 'gb', 'in', 'ca', 'de']
    
    # Randomly select 3-6 skills
    num_skills = random.randint(3, 6)
    skills = random.sample(mock_skills, num_skills)
    company = random.choice(mock_companies)
    country = random.choice(mock_countries)
    
    total_jobs += 1
    
    # Update skill counts
    for skill in skills:
        skill_counts[skill] += 1
        skill_companies[skill].add(company)
    
    # Update company counts
    company_counts[company] += 1
    
    # Update country demand
    for skill in skills:
        country_demand[country][skill] += 1
    
    # Update salary data (mock salaries)
    salary_map = {
        'Python': 120000, 'TypeScript': 115000, 'SQL': 100000, 'Java': 110000,
        'AWS': 130000, 'Docker': 115000, 'Kubernetes': 125000, 'React': 105000,
        'Node.js': 108000, 'Go': 135000
    }
    for skill in skills:
        if skill in salary_map:
            salary_by_skill[skill].append(salary_map[skill] + random.randint(-15000, 15000))
            if len(salary_by_skill[skill]) > 50:
                salary_by_skill[skill].pop(0)
    
    # Store recent jobs
    recent_jobs.insert(0, {
        'timestamp': datetime.now().isoformat(),
        'title': f"{random.choice(['Senior', 'Lead', 'Junior', 'Staff'])} {random.choice(['Software', 'Data', 'DevOps', 'Cloud'])} Engineer",
        'skills': skills,
        'company': company,
        'location': random.choice(['Remote', 'New York', 'San Francisco', 'London', 'Bangalore'])
    })
    if len(recent_jobs) > 15:
        recent_jobs.pop()
    
    # Store skill history
    for skill in skills:
        skill_history.append({
            'skill': skill,
            'timestamp': datetime.now().timestamp()
        })
        if len(skill_history) > 500:
            skill_history.pop(0)

def calculate_skill_velocity(skill):
    """Calculate how fast a skill is growing (mentions per minute)"""
    last_minute = datetime.now().timestamp() - 60
    recent = [h for h in skill_history if h['skill'] == skill and h['timestamp'] > last_minute]
    return len(recent)

def get_trending_skills():
    """Get trending skills with velocity and trend direction"""
    sorted_skills = sorted(skill_counts.items(), key=lambda x: x[1], reverse=True)[:15]
    
    result = []
    for skill, count in sorted_skills:
        velocity = calculate_skill_velocity(skill)
        recent_count = len([h for h in skill_history if h['skill'] == skill and h['timestamp'] > datetime.now().timestamp() - 300])
        
        # Determine trend direction
        if velocity > 5:
            trend = 'up'
        elif velocity < 2:
            trend = 'down'
        else:
            trend = 'stable'
        
        result.append({
            'rank': len(result) + 1,
            'skill': skill,
            'mentions': count,
            'companies': len(skill_companies.get(skill, set())),
            'velocity': velocity,
            'trend': trend,
            'recent': recent_count
        })
    
    return result

def get_top_companies():
    """Get top hiring companies"""
    sorted_companies = sorted(company_counts.items(), key=lambda x: x[1], reverse=True)[:10]
    return [{'name': c[0], 'jobs': c[1]} for c in sorted_companies]

def get_salary_insights():
    """Get average salary by skill"""
    insights = []
    for skill, salaries in salary_by_skill.items():
        if len(salaries) >= 3:
            avg = sum(salaries) / len(salaries)
            insights.append({
                'skill': skill,
                'salary': round(avg),
                'samples': len(salaries),
                'range': f"${round(min(salaries)/1000)}k - ${round(max(salaries)/1000)}k"
            })
    return sorted(insights, key=lambda x: x['salary'], reverse=True)[:10]

def get_country_demand():
    """Get skill demand by country"""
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
            'flag': country_names.get(country, country.upper())[:2],
            'skills': [{'name': s[0], 'count': s[1]} for s in top_skills]
        }
    return result

def get_market_stats():
    """Get overall market statistics"""
    runtime = (datetime.now() - start_time).total_seconds() / 60
    jobs_per_minute = total_jobs / max(runtime, 1)
    
    # Calculate growth rate
    if len(skill_history) > 0:
        unique_skills_last_hour = len(set([h['skill'] for h in skill_history if h['timestamp'] > datetime.now().timestamp() - 3600]))
        growth_rate = (unique_skills_last_hour / max(len(skill_counts), 1)) * 100
    else:
        growth_rate = 0
    
    return {
        'total_jobs': total_jobs,
        'unique_skills': len(skill_counts),
        'unique_companies': len(company_counts),
        'active_countries': len(country_demand),
        'runtime_minutes': round(runtime, 1),
        'jobs_per_minute': round(jobs_per_minute, 1),
        'growth_rate': round(growth_rate, 1),
        'data_source': 'Kafka (Real)' if use_kafka else 'Mock Data'
    }

def get_recent_activity():
    """Get recent job postings"""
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

@app.route('/api/search')
def search_skills():
    query = request.args.get('q', '').lower()
    if not query:
        return jsonify([])
    
    results = [{'skill': s, 'count': c, 'companies': len(skill_companies.get(s, set()))} 
               for s, c in skill_counts.items() if query in s.lower()]
    return jsonify(results[:20])

@socketio.on('connect')
def handle_connect():
    print('✅ Client connected to dashboard')
    emit('connected', {'message': 'Connected to Real-Time Job Market Dashboard', 'source': 'Kafka' if use_kafka else 'Mock Data'})

if __name__ == '__main__':
    # Start data consumer thread
    consumer_thread = threading.Thread(target=consume_kafka_messages, daemon=True)
    consumer_thread.start()
    
    # Start update emitter thread
    update_thread = threading.Thread(target=emit_updates, daemon=True)
    update_thread.start()
    
    print("=" * 60)
    print("🚀 Job Market Intelligence Dashboard")
    print("=" * 60)
    print(f"📊 Data Source: {'Kafka (Real-Time)' if use_kafka else 'Mock Data (Demo Mode)'}")
    print("🌐 Dashboard: http://localhost:5000")
    print("=" * 60)
    
    socketio.run(app, host='0.0.0.0', port=5000, debug=False, allow_unsafe_werkzeug=True)