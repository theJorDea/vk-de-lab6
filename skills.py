import re
TERMS = {
    'python': r'python|питон', 'django': r'django', 'fastapi': r'fastapi|fast api',
    'flask': r'flask', 'sql': r'sql', 'postgresql': r'postgresql|postgres',
    'mysql': r'mysql', 'redis': r'redis', 'mongodb': r'mongodb',
    'clickhouse': r'clickhouse', 'docker': r'docker', 'kubernetes': r'kubernetes|k8s',
    'linux': r'linux', 'git': r'git', 'ci/cd': r'ci\s*[/&-]\s*cd',
    'gitlab': r'gitlab', 'github actions': r'github actions', 'jenkins': r'jenkins',
    'kafka': r'kafka', 'rabbitmq': r'rabbitmq', 'celery': r'celery',
    'asyncio': r'asyncio', 'sqlalchemy': r'sqlalchemy', 'pytest': r'pytest',
    'selenium': r'selenium', 'playwright': r'playwright', 'rest': r'rest|restful',
    'grpc': r'grpc', 'graphql': r'graphql', 'pandas': r'pandas', 'numpy': r'numpy',
    'pytorch': r'pytorch', 'tensorflow': r'tensorflow', 'spark': r'(?:apache )?spark|pyspark',
    'airflow': r'airflow', 'dbt': r'dbt', 'java': r'java', 'go': r'golang|go',
    'javascript': r'javascript|js', 'typescript': r'typescript|ts',
    'react': r'react(?:\.js)?', 'vue': r'vue(?:\.js)?', 'bash': r'bash',
    'ansible': r'ansible', 'terraform': r'terraform', 'prometheus': r'prometheus',
    'grafana': r'grafana', 'nginx': r'nginx', 'aws': r'aws', 's3': r's3',
    'llm': r'llm', 'machine learning': r'machine learning|машинно\w* обучени\w*',
    'etl': r'etl|elt', 'elasticsearch': r'elasticsearch|elastic search',
    'oop': r'oop|ооп', 'drf': r'drf|django rest framework', 'html': r'html', 'css': r'css',
}
PATTERNS = {name: re.compile(r'(?<!\w)(?:' + pattern + r')(?!\w)', re.I)
            for name, pattern in TERMS.items()}


