from flask import Flask, jsonify, request

app = Flask(__name__)

@app.route('/health', methods=['GET'])
def health():
    return jsonify(status="ok", service="sensor-api")

@app.route('/api/v1/readings', methods=['GET'])
def get_readings():
    return jsonify(message="API is running - ready to receive data")

@app.route('/api/v1/readings', methods=['POST'])
def add_reading():
    data = request.get_json()
    return jsonify(
        status="success",
        received=data,
        message="Reading received successfully"
    ), 201

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)
