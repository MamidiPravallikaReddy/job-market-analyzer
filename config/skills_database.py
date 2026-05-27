# Skill keywords database for job matching
SKILLS_DATABASE = {
    'Programming': {
        'Python': ['python', 'django', 'flask', 'pandas', 'numpy'],
        'Java': ['java', 'spring', 'springboot', 'maven'],
        'JavaScript': ['javascript', 'node.js', 'react', 'angular', 'vue'],
        'TypeScript': ['typescript', 'ts'],
        'Go': ['golang', 'go language'],
        'SQL': ['sql', 'postgresql', 'mysql', 'database']
    },
    'Cloud & DevOps': {
        'AWS': ['aws', 'amazon web services', 'ec2', 's3'],
        'Docker': ['docker', 'container'],
        'Kubernetes': ['kubernetes', 'k8s', 'kube'],
        'Terraform': ['terraform', 'iac'],
        'Jenkins': ['jenkins', 'ci/cd']
    },
    'Data & AI': {
        'Spark': ['spark', 'pyspark', 'databricks'],
        'Kafka': ['kafka', 'apache kafka'],
        'TensorFlow': ['tensorflow', 'keras'],
        'PyTorch': ['pytorch', 'torch'],
        'Scikit-learn': ['scikit-learn', 'sklearn']
    }
}

def extract_skills_from_text(text):
    """Extract skills from job description text"""
    text_lower = text.lower()
    detected_skills = []
    
    for category in SKILLS_DATABASE.values():
        for skill_name, keywords in category.items():
            for keyword in keywords:
                if keyword in text_lower:
                    detected_skills.append(skill_name)
                    break
    
    return list(set(detected_skills))