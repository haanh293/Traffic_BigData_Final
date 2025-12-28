import requests
import json
import time
import os
from datetime import datetime
import glob

# --- CẤU HÌNH ---
API_KEY = "K7gm00GDy2XMoSydgaT3UKsG5rzaqafJ"  

# Toạ độ khung hình chữ nhật (Bounding Box) khu vực nội thành HÀ NỘI.
BBOX = "105.76,20.96,105.90,21.06" 

# Thư mục lưu dữ liệu
DATA_FOLDER = "data_raw"

# URL của TomTom Incident Details API
BASE_URL = f"https://api.tomtom.com/traffic/services/5/incidentDetails"

def get_traffic_data():
    # Các tham số gửi lên API
    params = {
        'key': API_KEY,
        'bbox': BBOX,
        'fields': '{incidents{type,geometry{type,coordinates},properties{iconCategory,magnitudeOfDelay,startTime,endTime,from,to,length}}}',
        'language': 'en-GB'
    }

    try:
        response = requests.get(BASE_URL, params=params)
        
        if response.status_code == 200:
            data = response.json()
            return data
        else:
            print(f"Lỗi gọi API: {response.status_code} - {response.text}")
            return None
    except Exception as e:
        print(f"Lỗi kết nối: {e}")
        return None

def save_data(data):
    if not os.path.exists(DATA_FOLDER):
        os.makedirs(DATA_FOLDER)
    
    # 1. Lưu file mới
    filename = f"traffic_{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.json"
    filepath = os.path.join(DATA_FOLDER, filename)
    
    with open(filepath, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, indent=4)
    print(f"✅ Đã lưu: {filename}")

    # 2. Dọn dẹp: Chỉ giữ lại 100 file gần nhất
    files = glob.glob(os.path.join(DATA_FOLDER, "*.json"))
    files.sort(key=os.path.getmtime)
    
    if len(files) > 100:
        num_to_delete = len(files) - 100
        for i in range(num_to_delete):
            try:
                os.remove(files[i])
                print(f"🗑️ Đã xoá file cũ: {files[i]}")
            except Exception as e:
                pass

# --- PHẦN QUAN TRỌNG BẠN BỊ THIẾU ---
if __name__ == "__main__":
    print("🚀 Bắt đầu thu thập dữ liệu giao thông (Nhấn Ctrl+C để dừng)...")
    while True:
        traffic_data = get_traffic_data()
        
        if traffic_data:
            save_data(traffic_data)
        
        # Đợi 60 giây trước khi gọi lần tiếp theo
        print("⏳ Đang đợi 60s cho lần quét tiếp theo...")
        time.sleep(60)