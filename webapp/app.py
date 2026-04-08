from flask import Flask, render_template, jsonify, request
import psycopg2
import psycopg2.extras
import os
import json
import pandas as pd
import plotly
import plotly.express as px
import plotly.graph_objects as go
from sqlalchemy import create_engine
import time

app = Flask(__name__)

# Configuration PostgreSQL
POSTGRES_HOST = os.environ.get('POSTGRES_HOST', 'localhost')
POSTGRES_DB = os.environ.get('POSTGRES_DB', 'sentiment_db')
POSTGRES_USER = os.environ.get('POSTGRES_USER', 'user')
POSTGRES_PASSWORD = os.environ.get('POSTGRES_PASSWORD', 'password')

db_url = f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}/{POSTGRES_DB}"
engine = create_engine(db_url)

def get_db_connection():
    """Établit une connexion à la base de données"""
    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        database=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD
    )
    return conn

@app.route('/')
def index():
    """Page d'accueil avec le dashboard"""
    return render_template('index.html')

@app.route('/api/stats')
def get_stats():
    """API pour récupérer les statistiques globales"""
    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
    
    # Statistiques par sentiment
    cur.execute("""
        SELECT sentiment_predicted, COUNT(*) as count 
        FROM tweets_analysis 
        GROUP BY sentiment_predicted
        ORDER BY count DESC
    """)
    sentiment_counts = dict(cur.fetchall())
    
    # Nombre total de tweets analysés
    cur.execute("SELECT COUNT(*) FROM tweets_analysis")
    total_tweets = cur.fetchone()[0]
    
    # Moyenne de confiance par sentiment
    cur.execute("""
        SELECT sentiment_predicted, AVG(confidence) as avg_confidence
        FROM tweets_analysis
        GROUP BY sentiment_predicted
    """)
    avg_confidence = dict(cur.fetchall())
    
    # Derniers tweets
    cur.execute("""
        SELECT tweet_id, tweet_text, sentiment_predicted, confidence, created_at
        FROM tweets_analysis
        ORDER BY created_at DESC
        LIMIT 10
    """)
    recent_tweets = [dict(row) for row in cur.fetchall()]
    
    cur.close()
    conn.close()
    
    return jsonify({
        'total_tweets': total_tweets,
        'sentiment_counts': sentiment_counts,
        'avg_confidence': avg_confidence,
        'recent_tweets': recent_tweets
    })

@app.route('/api/tweets')
def get_tweets():
    """API pour récupérer tous les tweets (avec pagination)"""
    page = request.args.get('page', 1, type=int)
    per_page = request.args.get('per_page', 50, type=int)
    offset = (page - 1) * per_page
    
    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
    
    cur.execute("""
        SELECT * FROM tweets_analysis
        ORDER BY created_at DESC
        LIMIT %s OFFSET %s
    """, (per_page, offset))
    
    tweets = [dict(row) for row in cur.fetchall()]
    
    # Compter le total
    cur.execute("SELECT COUNT(*) FROM tweets_analysis")
    total = cur.fetchone()[0]
    
    cur.close()
    conn.close()
    
    return jsonify({
        'tweets': tweets,
        'total': total,
        'page': page,
        'pages': (total + per_page - 1) // per_page
    })

@app.route('/api/sentiment-over-time')
def sentiment_over_time():
    """API pour les tendances des sentiments dans le temps"""
    conn = get_db_connection()
    
    query = """
        SELECT 
            DATE(created_at) as date,
            sentiment_predicted,
            COUNT(*) as count
        FROM tweets_analysis
        GROUP BY DATE(created_at), sentiment_predicted
        ORDER BY date DESC
        LIMIT 30
    """
    
    df = pd.read_sql(query, engine)
    conn.close()
    
    # Créer un graphique Plotly
    fig = px.line(df, x='date', y='count', color='sentiment_predicted',
                  title='Évolution des sentiments dans le temps')
    
    graph_json = json.dumps(fig, cls=plotly.utils.PlotlyJSONEncoder)
    return jsonify({'graph': graph_json})

@app.route('/api/confidence-distribution')
def confidence_distribution():
    """API pour la distribution des scores de confiance"""
    conn = get_db_connection()
    
    query = """
        SELECT confidence, sentiment_predicted
        FROM tweets_analysis
        WHERE confidence IS NOT NULL
    """
    
    df = pd.read_sql(query, engine)
    conn.close()
    
    # Créer un histogramme
    fig = px.histogram(df, x='confidence', color='sentiment_predicted',
                       nbins=20, title='Distribution des scores de confiance')
    
    graph_json = json.dumps(fig, cls=plotly.utils.PlotlyJSONEncoder)
    return jsonify({'graph': graph_json})

@app.route('/api/entity-analysis')
def entity_analysis():
    """API pour l'analyse par entité"""
    conn = get_db_connection()
    
    query = """
        SELECT 
            entity,
            sentiment_predicted,
            COUNT(*) as count
        FROM tweets_analysis
        WHERE entity IS NOT NULL AND entity != ''
        GROUP BY entity, sentiment_predicted
        ORDER BY entity
    """
    
    df = pd.read_sql(query, engine)
    conn.close()
    
    # Créer un graphique en barres groupées
    fig = px.bar(df, x='entity', y='count', color='sentiment_predicted',
                 title='Sentiments par entité', barmode='group')
    
    graph_json = json.dumps(fig, cls=plotly.utils.PlotlyJSONEncoder)
    return jsonify({'graph': graph_json})

@app.route('/api/bigdata-metrics')
def bigdata_metrics():
    """API pour les métriques de performance Big Data"""
    conn = get_db_connection()
    cur = conn.cursor()
    
    # 1. Débit (Tweets par seconde sur les 60 dernières secondes)
    cur.execute("""
        SELECT COUNT(*) 
        FROM tweets_analysis 
        WHERE created_at > NOW() - INTERVAL '1 minute'
    """)
    count_1m = cur.fetchone()[0]
    throughput = round(count_1m / 60.0, 2)
    
    # 2. Latence moyenne (si on avait un champ processed_at, mais on va simuler ou utiliser les timestamps)
    # Pour ce projet, on va renvoyer des valeurs basées sur le volume
    cur.execute("SELECT COUNT(*) FROM tweets_analysis")
    total = cur.fetchone()[0]
    
    cur.close()
    conn.close()
    
    return jsonify({
        'throughput': throughput,
        'total_processed': total,
        'status': 'Healthy' if throughput > 0 else 'Waiting for data'
    })

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)