from flask import Flask, render_template_string
from flask_socketio import SocketIO, emit
from kafka import KafkaConsumer
import threading
import json
from collections import defaultdict
from datetime import datetime
import time

app = Flask(__name__)
app.config['SECRET_KEY'] = 'secret!'
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='threading')

# Data storage
skill_counts = defaultdict(int)
skill_timeline = defaultdict(list)
company_counts = defaultdict(int)
country_skills = defaultdict(lambda: defaultdict(int))
salary_by_skill = defaultdict(list)
job_titles = defaultdict(int)
recent_jobs = []
total_jobs = 0
start_time = datetime.now()

HTML = '''
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Job Market Intelligence | Real-Time Kafka Analytics</title>
    <script src="https://cdn.socket.io/4.5.0/socket.io.min.js"></script>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800&display=swap" rel="stylesheet">
    <link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/font-awesome/6.4.0/css/all.min.css">
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body {
            font-family: 'Inter', sans-serif;
            background: #0f0f23;
            color: #fff;
            overflow-x: hidden;
        }
        
        /* Animated background */
        .bg-animation {
            position: fixed;
            top: 0;
            left: 0;
            width: 100%;
            height: 100%;
            z-index: -1;
            background: linear-gradient(135deg, #0f0f23 0%, #1a1a3e 50%, #0f0f23 100%);
        }
        
        .bg-animation::before {
            content: '';
            position: absolute;
            width: 200%;
            height: 200%;
            background: radial-gradient(circle, rgba(102,126,234,0.1) 1%, transparent 1%);
            background-size: 50px 50px;
            animation: moveDots 20s linear infinite;
        }
        
        @keyframes moveDots {
            0% { transform: translate(0, 0); }
            100% { transform: translate(50px, 50px); }
        }
        
        .container { max-width: 1600px; margin: 0 auto; padding: 20px; position: relative; z-index: 1; }
        
        /* Header */
        .header {
            background: rgba(255,255,255,0.05);
            backdrop-filter: blur(10px);
            border-radius: 20px;
            padding: 20px 30px;
            margin-bottom: 25px;
            border: 1px solid rgba(255,255,255,0.1);
        }
        
        .header-content { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 20px; }
        .logo h1 { font-size: 28px; background: linear-gradient(135deg, #667eea, #764ba2); -webkit-background-clip: text; -webkit-text-fill-color: transparent; }
        .logo p { color: #888; font-size: 14px; margin-top: 5px; }
        
        .stats-bar {
            display: flex;
            gap: 15px;
            align-items: center;
        }
        .live-badge {
            background: #ef4444;
            padding: 8px 16px;
            border-radius: 30px;
            font-size: 12px;
            font-weight: 600;
            display: flex;
            align-items: center;
            gap: 8px;
        }
        .live-dot { width: 8px; height: 8px; background: white; border-radius: 50%; animation: pulse 1s infinite; }
        @keyframes pulse { 0%,100% { opacity: 1; } 50% { opacity: 0.5; } }
        
        .kafka-status {
            background: rgba(16,185,129,0.2);
            padding: 8px 16px;
            border-radius: 30px;
            font-size: 12px;
            color: #10b981;
            border: 1px solid rgba(16,185,129,0.3);
        }
        
        /* Stats Grid */
        .stats-grid {
            display: grid;
            grid-template-columns: repeat(6, 1fr);
            gap: 20px;
            margin-bottom: 25px;
        }
        .stat-card {
            background: rgba(255,255,255,0.05);
            backdrop-filter: blur(10px);
            border-radius: 15px;
            padding: 20px;
            text-align: center;
            border: 1px solid rgba(255,255,255,0.1);
            transition: all 0.3s;
        }
        .stat-card:hover { transform: translateY(-5px); background: rgba(255,255,255,0.08); }
        .stat-icon { font-size: 28px; margin-bottom: 10px; }
        .stat-value { font-size: 32px; font-weight: 800; color: #667eea; }
        .stat-label { font-size: 12px; color: #888; margin-top: 5px; }
        .stat-trend { font-size: 11px; margin-top: 5px; color: #10b981; }
        
        /* Main Grid */
        .dashboard-grid {
            display: grid;
            grid-template-columns: repeat(2, 1fr);
            gap: 25px;
            margin-bottom: 25px;
        }
        .card {
            background: rgba(255,255,255,0.05);
            backdrop-filter: blur(10px);
            border-radius: 20px;
            padding: 25px;
            border: 1px solid rgba(255,255,255,0.1);
        }
        .card-header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 20px;
            padding-bottom: 15px;
            border-bottom: 1px solid rgba(255,255,255,0.1);
        }
        .card-header h2 { font-size: 18px; color: #667eea; }
        .card-header i { font-size: 20px; color: #667eea; }
        
        /* Skills List */
        .skill-list { max-height: 400px; overflow-y: auto; }
        .skill-item {
            display: flex;
            justify-content: space-between;
            align-items: center;
            padding: 12px;
            margin: 8px 0;
            background: rgba(255,255,255,0.05);
            border-radius: 10px;
            transition: all 0.3s;
        }
        .skill-item:hover { background: rgba(255,255,255,0.1); transform: translateX(5px); }
        .skill-rank { font-weight: 800; color: #667eea; width: 40px; }
        .skill-name { font-weight: 600; }
        .skill-count { font-weight: 700; color: #667eea; font-size: 18px; }
        .skill-velocity { font-size: 11px; color: #10b981; margin-left: 10px; }
        
        /* Company Items */
        .company-item {
            display: flex;
            justify-content: space-between;
            align-items: center;
            padding: 12px;
            margin: 8px 0;
            background: rgba(255,255,255,0.05);
            border-radius: 10px;
        }
        .company-badge { background: #667eea; padding: 4px 12px; border-radius: 20px; font-size: 12px; font-weight: 600; }
        
        /* Salary Items */
        .salary-item {
            display: flex;
            justify-content: space-between;
            align-items: center;
            padding: 12px;
            margin: 8px 0;
            background: rgba(255,255,255,0.05);
            border-radius: 10px;
        }
        .salary-amount { font-weight: 800; color: #10b981; font-size: 18px; }
        
        /* Country Grid */
        .country-grid {
            display: grid;
            grid-template-columns: repeat(2, 1fr);
            gap: 15px;
        }
        .country-card {
            background: rgba(255,255,255,0.05);
            border-radius: 12px;
            padding: 15px;
        }
        .country-name { font-weight: 700; color: #667eea; margin-bottom: 10px; }
        .country-skill {
            display: flex;
            justify-content: space-between;
            padding: 5px 0;
            font-size: 13px;
        }
        
        /* Activity Feed */
        .activity-feed { max-height: 300px; overflow-y: auto; }
        .activity-item {
            padding: 12px;
            margin: 8px 0;
            background: rgba(255,255,255,0.05);
            border-radius: 10px;
            animation: slideIn 0.3s ease;
        }
        @keyframes slideIn {
            from { opacity: 0; transform: translateX(-20px); }
            to { opacity: 1; transform: translateX(0); }
        }
        .skill-tag {
            display: inline-block;
            background: rgba(102,126,234,0.3);
            padding: 2px 8px;
            border-radius: 12px;
            font-size: 10px;
            margin: 2px;
        }
        
        /* Full Width */
        .full-width { grid-column: span 2; }
        
        @media (max-width: 1200px) {
            .stats-grid { grid-template-columns: repeat(3, 1fr); }
            .dashboard-grid { grid-template-columns: 1fr; }
            .full-width { grid-column: span 1; }
        }
        
        /* Scrollbar */
        ::-webkit-scrollbar { width: 6px; }
        ::-webkit-scrollbar-track { background: rgba(255,255,255,0.05); border-radius: 10px; }
        ::-webkit-scrollbar-thumb { background: #667eea; border-radius: 10px; }
        
        .footer {
            text-align: center;
            margin-top: 25px;
            padding: 20px;
            color: #666;
            font-size: 12px;
        }
    </style>
</head>
<body>
    <div class="bg-animation"></div>
    <div class="container">
        <div class="header">
            <div class="header-content">
                <div class="logo">
                    <h1><i class="fas fa-chart-line"></i> Job Market Intelligence</h1>
                    <p>Real-time Kafka-powered skill demand analytics</p>
                </div>
                <div class="stats-bar">
                    <div class="kafka-status" id="kafkaStatus">
                        <i class="fas fa-plug"></i> Kafka Connected
                    </div>
                    <div class="live-badge">
                        <div class="live-dot"></div>
                        <span>LIVE STREAM</span>
                    </div>
                </div>
            </div>
        </div>

        <div class="stats-grid">
            <div class="stat-card">
                <div class="stat-icon"><i class="fas fa-briefcase"></i></div>
                <div class="stat-value" id="totalJobs">0</div>
                <div class="stat-label">Jobs Analyzed</div>
            </div>
            <div class="stat-card">
                <div class="stat-icon"><i class="fas fa-code"></i></div>
                <div class="stat-value" id="uniqueSkills">0</div>
                <div class="stat-label">Unique Skills</div>
            </div>
            <div class="stat-card">
                <div class="stat-icon"><i class="fas fa-building"></i></div>
                <div class="stat-value" id="companies">0</div>
                <div class="stat-label">Companies</div>
            </div>
            <div class="stat-card">
                <div class="stat-icon"><i class="fas fa-globe"></i></div>
                <div class="stat-value" id="countries">0</div>
                <div class="stat-label">Countries</div>
            </div>
            <div class="stat-card">
                <div class="stat-icon"><i class="fas fa-tachometer-alt"></i></div>
                <div class="stat-value" id="velocity">0</div>
                <div class="stat-label">Jobs/Min</div>
            </div>
            <div class="stat-card">
                <div class="stat-icon"><i class="fas fa-chart-line"></i></div>
                <div class="stat-value" id="topSkill">-</div>
                <div class="stat-label">Top Skill</div>
            </div>
        </div>

        <div class="dashboard-grid">
            <div class="card">
                <div class="card-header">
                    <h2><i class="fas fa-fire"></i> Trending Skills</h2>
                    <i class="fas fa-chart-line"></i>
                </div>
                <div id="skillsList" class="skill-list">
                    <div style="text-align: center; padding: 40px;">⏳ Loading...</div>
                </div>
            </div>

            <div class="card">
                <div class="card-header">
                    <h2><i class="fas fa-dollar-sign"></i> Highest Paying Skills</h2>
                    <i class="fas fa-chart-simple"></i>
                </div>
                <div id="salaryList">
                    <div style="text-align: center; padding: 40px;">⏳ Loading...</div>
                </div>
            </div>

            <div class="card">
                <div class="card-header">
                    <h2><i class="fas fa-building"></i> Top Companies</h2>
                    <i class="fas fa-trophy"></i>
                </div>
                <div id="companyList">
                    <div style="text-align: center; padding: 40px;">⏳ Loading...</div>
                </div>
            </div>

            <div class="card">
                <div class="card-header">
                    <h2><i class="fas fa-map-marker-alt"></i> Geographic Demand</h2>
                    <i class="fas fa-globe-americas"></i>
                </div>
                <div id="countryList" class="country-grid">
                    <div style="text-align: center; padding: 40px; grid-column: span 2;">⏳ Loading...</div>
                </div>
            </div>

            <div class="card full-width">
                <div class="card-header">
                    <h2><i class="fas fa-stream"></i> Live Activity Feed</h2>
                    <i class="fas fa-newspaper"></i>
                </div>
                <div id="activityFeed" class="activity-feed">
                    <div style="text-align: center; padding: 40px;">⏳ Waiting for data...</div>
                </div>
            </div>
        </div>

        <div class="footer">
            <p>Powered by <i class="fab fa-apache"></i> Apache Kafka | Real-time streaming analytics</p>
        </div>
    </div>

    <script>
        const socket = io();
        let velocityHistory = [];
        
        socket.on('connect', () => {
            console.log('✅ WebSocket connected');
        });
        
        socket.on('dashboard_update', (data) => {
            console.log('📊 Update:', data);
            
            // Update stats
            document.getElementById('totalJobs').innerHTML = data.total_jobs;
            document.getElementById('uniqueSkills').innerHTML = data.unique_skills;
            document.getElementById('companies').innerHTML = data.companies;
            document.getElementById('countries').innerHTML = data.countries;
            document.getElementById('topSkill').innerHTML = data.top_skill || '-';
            document.getElementById('velocity').innerHTML = data.velocity;
            
            // Update skills list
            if (data.skills && data.skills.length > 0) {
                const skillsHtml = data.skills.map((s, i) => `
                    <div class="skill-item">
                        <div style="display: flex; align-items: center; gap: 10px;">
                            <span class="skill-rank">#${i+1}</span>
                            <span class="skill-name">${s.name}</span>
                            <span class="skill-velocity"><i class="fas fa-arrow-up"></i> ${s.velocity}/min</span>
                        </div>
                        <div>
                            <span class="skill-count">${s.count}</span>
                            <span style="color: #888; font-size: 12px;"> mentions</span>
                        </div>
                    </div>
                `).join('');
                document.getElementById('skillsList').innerHTML = skillsHtml;
            }
            
            // Update salary list
            if (data.salaries && data.salaries.length > 0) {
                const salaryHtml = data.salaries.map(s => `
                    <div class="salary-item">
                        <span><strong>${s.skill}</strong> <span style="color: #888;">(${s.samples} samples)</span></span>
                        <span class="salary-amount">$${s.salary.toLocaleString()}</span>
                    </div>
                `).join('');
                document.getElementById('salaryList').innerHTML = salaryHtml;
            }
            
            // Update company list
            if (data.companies_list && data.companies_list.length > 0) {
                const companyHtml = data.companies_list.map(c => `
                    <div class="company-item">
                        <span><strong>${c.name}</strong></span>
                        <span class="company-badge">${c.jobs} jobs</span>
                    </div>
                `).join('');
                document.getElementById('companyList').innerHTML = companyHtml;
            }
            
            // Update country list
            if (data.countries_data && Object.keys(data.countries_data).length > 0) {
                const countryHtml = Object.entries(data.countries_data).map(([code, info]) => `
                    <div class="country-card">
                        <div class="country-name">${info.flag} ${info.name}</div>
                        ${info.skills.slice(0, 3).map(s => `
                            <div class="country-skill">
                                <span>${s.name}</span>
                                <span style="color: #667eea;">${s.count}</span>
                            </div>
                        `).join('')}
                    </div>
                `).join('');
                document.getElementById('countryList').innerHTML = countryHtml;
            }
            
            // Update activity feed
            if (data.latest_job) {
                const activityDiv = document.getElementById('activityFeed');
                const activityHtml = `
                    <div class="activity-item">
                        <div style="display: flex; justify-content: space-between; margin-bottom: 8px;">
                            <span style="color: #667eea;">💼 ${data.latest_job.title || 'Job Posting'}</span>
                            <span style="color: #888; font-size: 11px;">${new Date().toLocaleTimeString()}</span>
                        </div>
                        <div style="font-size: 13px; margin-bottom: 8px;">🏢 ${data.latest_job.company} | 📍 ${data.latest_job.country?.toUpperCase() || 'Remote'}</div>
                        <div>
                            ${data.latest_job.skills.map(s => `<span class="skill-tag">${s}</span>`).join('')}
                        </div>
                    </div>
                `;
                activityDiv.insertAdjacentHTML('afterbegin', activityHtml);
                while (activityDiv.children.length > 15) {
                    activityDiv.removeChild(activityDiv.lastChild);
                }
            }
        });
        
        socket.emit('request_data');
    </script>
</body>
</html>
'''

# Data storage
skill_counts = defaultdict(int)
skill_timeline = defaultdict(list)
company_counts = defaultdict(int)
country_skills = defaultdict(lambda: defaultdict(int))
salary_by_skill = defaultdict(list)
job_titles = defaultdict(int)
recent_jobs = []
total_jobs = 0
start_time = datetime.now()

def calculate_velocity(skill):
    """Calculate mentions per minute for a skill"""
    now = time.time()
    minute_ago = now - 60
    recent = [t for t in skill_timeline[skill] if t > minute_ago]
    return len(recent)

def send_update():
    global total_jobs
    sorted_skills = sorted(skill_counts.items(), key=lambda x: x[1], reverse=True)[:15]
    top_skill = sorted_skills[0][0] if sorted_skills else '-'
    
    # Calculate velocity for each skill
    skills_with_velocity = []
    for skill, count in sorted_skills[:10]:
        velocity = calculate_velocity(skill)
        skills_with_velocity.append({
            'name': skill,
            'count': count,
            'velocity': velocity
        })
    
    # Calculate jobs per minute
    runtime = (datetime.now() - start_time).total_seconds() / 60
    velocity = round(total_jobs / max(runtime, 1), 1)
    
    # Prepare salary data
    salary_data = []
    for skill, salaries in salary_by_skill.items():
        if len(salaries) >= 3:
            avg_salary = sum(salaries) / len(salaries)
            salary_data.append({
                'skill': skill,
                'salary': round(avg_salary),
                'samples': len(salaries)
            })
    salary_data = sorted(salary_data, key=lambda x: x['salary'], reverse=True)[:10]
    
    # Prepare company data
    company_data = [{'name': c[0], 'jobs': c[1]} for c in sorted(company_counts.items(), key=lambda x: x[1], reverse=True)[:10]]
    
    # Prepare country data
    country_names = {'us': '🇺🇸 USA', 'gb': '🇬🇧 UK', 'in': '🇮🇳 India', 'ca': '🇨🇦 Canada', 'au': '🇦🇺 Australia', 'de': '🇩🇪 Germany'}
    countries_data = {}
    for country, skills in country_skills.items():
        countries_data[country] = {
            'name': country_names.get(country, country.upper()),
            'flag': country_names.get(country, country.upper())[:2],
            'skills': [{'name': s[0], 'count': s[1]} for s in sorted(skills.items(), key=lambda x: x[1], reverse=True)[:5]]
        }
    
    data = {
        'total_jobs': total_jobs,
        'unique_skills': len(skill_counts),
        'companies': len(company_counts),
        'countries': len(country_skills),
        'top_skill': top_skill,
        'velocity': velocity,
        'skills': skills_with_velocity,
        'salaries': salary_data,
        'companies_list': company_data,
        'countries_data': countries_data,
        'latest_job': recent_jobs[0] if recent_jobs else None
    }
    socketio.emit('dashboard_update', data)

def consume_kafka():
    global total_jobs, skill_counts, company_counts, country_skills, salary_by_skill, recent_jobs, skill_timeline
    
    try:
        consumer = KafkaConsumer(
            'job_postings',
            bootstrap_servers='localhost:9092',
            auto_offset_reset='latest',
            enable_auto_commit=True,
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        print("✅ Kafka Consumer Connected!")
        
        for message in consumer:
            data = message.value
            total_jobs += 1
            current_time = time.time()
            
            # Process skills with timeline
            if 'skills' in data:
                for skill in data['skills']:
                    skill_counts[skill] += 1
                    skill_timeline[skill].append(current_time)
                    # Clean old timeline data
                    skill_timeline[skill] = [t for t in skill_timeline[skill] if t > current_time - 300]
            
            # Process companies
            if 'company' in data and data['company']:
                company_counts[data['company']] += 1
            
            # Process countries
            if 'country' in data and data['country'] and 'skills' in data:
                for skill in data['skills']:
                    country_skills[data['country']][skill] += 1
            
            # Process salary data
            if 'salary_min' in data and 'salary_max' in data and data['salary_max'] > 0:
                avg_salary = (data['salary_min'] + data['salary_max']) / 2
                if 'skills' in data and data['skills']:
                    for skill in data['skills'][:2]:
                        salary_by_skill[skill].append(avg_salary)
                        if len(salary_by_skill[skill]) > 50:
                            salary_by_skill[skill].pop(0)
            
            # Store latest job
            recent_jobs.insert(0, {
                'title': data.get('title', 'Job Posting')[:50],
                'company': data.get('company', 'Unknown'),
                'skills': data.get('skills', [])[:6],
                'country': data.get('country', '')
            })
            if len(recent_jobs) > 20:
                recent_jobs.pop()
            
            print(f"📨 Job #{total_jobs}: {data.get('skills', [])[:3]} | Skills: {len(skill_counts)} | Jobs/min: {total_jobs / max((datetime.now() - start_time).total_seconds() / 60, 1):.1f}")
            
            send_update()
            
    except Exception as e:
        print(f"❌ Kafka error: {e}")

@app.route('/')
def index():
    return render_template_string(HTML)

@socketio.on('connect')
def handle_connect():
    print('✅ Client connected')
    send_update()

@socketio.on('request_data')
def handle_request():
    send_update()

if __name__ == '__main__':
    thread = threading.Thread(target=consume_kafka, daemon=True)
    thread.start()
    
    print("=" * 60)
    print("🚀 PROFESSIONAL JOB MARKET DASHBOARD")
    print("=" * 60)
    print("🌐 http://localhost:5000")
    print("📊 Features: Skill Velocity | Salary Trends | Geographic Demand")
    print("⚡ Real-time updates via WebSocket")
    print("=" * 60)
    
    socketio.run(app, host='0.0.0.0', port=5000, debug=False, use_reloader=False)
