from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import json
import time
import traceback
from websocket import create_connection, WebSocketConnectionClosedException
from collections import deque
from threading import Lock, Thread
from datetime import datetime
from flask import Flask, request, jsonify
from flask_cors import CORS

# Initialize Flask app with CORS
app = Flask(__name__)
CORS(app, resources={r"/*": {"origins": "*"}})

# Create Spark Session
spark = SparkSession.builder \
    .appName("EmojiEmotionProcessor") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3") \
    .getOrCreate()

# Define schema for the emoji data
schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("emoji", StringType(), True),
    StructField("timestamp", LongType(), True)
])

# Simple emoji emotion mapping
emoji_emotions = {
    "😂": "happy",
    "😊": "happy",
    "😄": "happy",
    "🤣": "happy",
    "😃": "happy",
    "👏": "happy",
    "🎉": "happy",
    "😢": "sad",
    "": "sad",
    "😔": "sad",
    "😞": "sad",
    "😡": "angry",
    "😠": "angry",
    "🤬": "angry",
    "😍": "love",
    "❤️": "love",
    "🥰": "love",
    "💕": "love",
    "🤔": "thinking",
    "🙌": "celebration",
    "👍": "approval"
}

# Emotion to emoji mapping
emotion_to_emoji = {
    "happy": "😊",
    "sad": "😢",
    "angry": "😡",
    "love": "😍",
    "thinking": "🤔",
    "celebration": "🎉",
    "approval": "👍",
    "neutral": "😐"
}

# Add these global variables
latest_results = deque(maxlen=100)
results_lock = Lock()

def get_dominant_emotion(emojis):
    try:
        # Initialize counters as a regular Python dictionary
        emotion_counts = dict()
        
        # Count emotions
        for emoji in emojis:
            emotion = emoji_emotions.get(emoji, "neutral")
            emotion_counts[emotion] = emotion_counts.get(emotion, 0) + 1
        
        print(f"Debug - Emotion counts before finding max: {emotion_counts}")
        
        # If no emotions were counted, return neutral
        if not emotion_counts:
            return "neutral", 0
        
        # Find the emotion with the highest count
        dominant_emotion = None
        max_count = -1
        
        for emotion, count in emotion_counts.items():
            if count > max_count:
                dominant_emotion = emotion
                max_count = count
        
        # If somehow we didn't find a dominant emotion, return neutral
        if dominant_emotion is None:
            return "neutral", 0
            
        print(f"Debug - Found dominant emotion: {dominant_emotion} with count: {max_count}")
        return dominant_emotion, max_count
        
    except Exception as e:
        print(f"Error in get_dominant_emotion: {str(e)}")
        traceback.print_exc()
        return "neutral", 0

def process_batch(df, epoch_id):
    try:
        if df.count() > 0:
            print(f"Processing batch with {df.count()} records")
            
            # Convert DataFrame to Python list
            emojis = []
            for row in df.select("emojis").collect():
                emojis.extend(row.emojis)
            
            print(f"Debug - Collected emojis: {emojis}")
            
            if not emojis:  # Skip if no emojis
                return
                
            # Count emojis using Python dictionary
            emoji_count_dict = dict()
            for emoji in emojis:
                emoji_count_dict[emoji] = emoji_count_dict.get(emoji, 0) + 1
            
            # Get dominant emotion using the fixed function
            dominant_emotion, count = get_dominant_emotion(emojis)
            result_emoji = emotion_to_emoji.get(dominant_emotion, "😐")
            
            # Create result with all necessary information
            result = {
                "timestamp": datetime.now().isoformat(),
                "window_stats": {
                    "total_emojis": len(emojis),
                    "emoji_counts": emoji_count_dict,
                    "dominant_emotion": dominant_emotion,
                    "dominant_count": count,
                    "result_emoji": result_emoji
                },
                "raw_emojis": emojis
            }
            
            # Store result in latest_results with lock
            with results_lock:
                latest_results.append(result)
                print(f"Stored new result. Current queue size: {len(latest_results)}")
                print(f"Latest result: {json.dumps(result, ensure_ascii=False)}")
            
            # Retry WebSocket connection up to 3 times
            max_retries = 3
            for attempt in range(max_retries):
                try:
                    ws = create_connection("ws://localhost:3001", timeout=5)
                    ws.send(json.dumps({
                        "type": "emotion_result",
                        "emoji": result_emoji,
                        "timestamp": time.time() * 1000,
                        "stats": result
                    }))
                    ws.close()
                    print("Successfully sent to WebSocket")
                    break
                except WebSocketConnectionClosedException:
                    print(f"WebSocket connection failed (attempt {attempt + 1}/{max_retries})")
                    if attempt == max_retries - 1:
                        print("Failed to connect to WebSocket after all retries")
                except Exception as ws_error:
                    print(f"WebSocket error: {str(ws_error)}")
                    traceback.print_exc()
                    if attempt == max_retries - 1:
                        print("Failed to send data after all retries")
                finally:
                    time.sleep(1)  # Wait a bit before retrying
                
    except Exception as e:
        print(f"Error processing batch: {str(e)}")
        traceback.print_exc()

# Add a new route for the root endpoint
@app.route('/', methods=['GET'])
def index():
    return """
    <html>
        <head>
            <title>Emoji Analytics</title>
            <meta http-equiv="refresh" content="2">
            <style>
                body { font-family: Arial; padding: 20px; }
                .emoji { font-size: 48px; }
                .stats { margin: 20px 0; }
            </style>
        </head>
        <body>
            <h1>Emoji Analytics Dashboard</h1>
            <div id="current-stats">
            </div>
            <script>
                function updateStats() {
                    fetch('/current-stats')
                        .then(response => response.json())
                        .then(data => {
                            if (data.status === 'success') {
                                const stats = data.result;
                                document.getElementById('current-stats').innerHTML = `
                                    <div class="emoji">${stats.window_stats.result_emoji}</div>
                                    <div class="stats">
                                        <h2>Current Emotion: ${stats.window_stats.dominant_emotion}</h2>
                                        <p>Total Emojis: ${stats.window_stats.total_emojis}</p>
                                        <h3>Emoji Counts:</h3>
                                        <pre>${JSON.stringify(stats.window_stats.emoji_counts, null, 2)}</pre>
                                    </div>
                                `;
                            }
                        })
                        .catch(error => console.error('Error:', error));
                }
                setInterval(updateStats, 2000);
                updateStats();
            </script>
        </body>
    </html>
    """

@app.route('/current-stats', methods=['GET'])
def get_current_stats():
    with results_lock:
        if latest_results:
            latest = latest_results[-1]
            print(f"Returning latest stats: {json.dumps(latest, ensure_ascii=False)}")
            response = jsonify({
                "status": "success",
                "result": latest
            })
            response.headers.add('Access-Control-Allow-Origin', '*')
            return response
        print("No results available yet")
        response = jsonify({
            "status": "error",
            "message": "No statistics available yet",
            "queue_size": len(latest_results)
        }), 404
        response[0].headers.add('Access-Control-Allow-Origin', '*')
        return response

@app.route('/stats', methods=['GET'])
def get_stats():
    with results_lock:
        results = list(latest_results)
        print(f"Returning all stats. Count: {len(results)}")
        return jsonify({
            "status": "success",
            "count": len(results),
            "results": results
        })

# Add a debug endpoint to check if the API is working
@app.route('/debug', methods=['GET'])
def debug():
    return jsonify({
        "status": "success",
        "message": "API is working",
        "queue_size": len(latest_results),
        "has_data": len(latest_results) > 0
    })

# Modify the streaming setup to use a shorter window
def start_streaming():
    try:
        print("Starting Spark Streaming...")
        df = spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "192.168.1.2:9092") \
            .option("subscribe", "emoji-stream") \
            .option("startingOffsets", "latest") \
            .load()
        
        print("Kafka stream initialized")
        
        # Parse value column as JSON
        parsed_df = df.select(
            from_json(
                col("value").cast("string"), 
                schema
            ).alias("data")
        ).select("data.*")
        
        # Convert timestamp from milliseconds to timestamp
        parsed_df = parsed_df.withColumn(
            "timestamp",
            from_unixtime(col("timestamp") / 1000)
        )
        
        # Process in windows
        windowed_df = parsed_df \
            .groupBy(window(col("timestamp"), "2 seconds", "2 seconds")) \
            .agg(collect_list("emoji").alias("emojis"))

        query = windowed_df \
            .writeStream \
            .outputMode("update") \
            .foreachBatch(process_batch) \
            .start()
        
        print("Streaming query started")
        return query
        
    except Exception as e:
        print(f"Error in start_streaming: {str(e)}")
        traceback.print_exc()
        raise

if __name__ == '__main__':
    try:
        print("Starting application...")
        # Start Spark streaming in a separate thread
        streaming_thread = Thread(target=lambda: start_streaming().awaitTermination())
        streaming_thread.daemon = True
        streaming_thread.start()
        print("Streaming thread started")
        
        # Run Flask app with debug mode enabled
        print("Starting Flask server on port 5001...")
        app.run(host='0.0.0.0', port=5001, debug=True)
    except Exception as e:
        print(f"Error in main: {str(e)}")
        traceback.print_exc()