Real-time Traffic Congestion Map
Dự án Big Data thu thập dữ liệu giao thông thời gian thực từ TomTom API, xử lý bằng Spark Streaming và hiển thị bản đồ nhiệt trên Grafana.


Yêu cầu cài đặt (Prerequisites)

1.Docker Desktop (Để chạy Cassandra & Grafana).

2.Java JDK 17 (Bắt buộc để chạy Spark).

3.(Chỉ dành cho Windows) Cài đặt Hadoop Winutils:
    -Tải winutils.exe và hadoop.dll.:
        +https://github.com/cdarlint/winutils/blob/master/hadoop-3.3.5/bin/hadoop.dll?raw=true
        +https://github.com/cdarlint/winutils/blob/master/hadoop-3.3.5/bin/hadoop.dll?raw=true
    -Lưu vào: C:\hadoop\bin\.(tạo thư mục như này rồi ném 2 cái file vừa tải vào)
    -Thêm biến môi trường C:\hadoop\bin. (search env trên máy -> Enviroment Variables... -> ở phần system variables tìm biến có trên là "path" rồi edit -> new -> thêm đường dẫn C:\hadoop\bin vào )

Cách chạy dự án
1. Mở terminal tại thư mục dự án và chạy: docker-compose up -d
2. Cài đặt thư viện : pip install -r requirements.txt
3. Khởi tạo Database :
    - Truy cập vào container Cassandra: docker exec -it cassandra-traffic cqlsh
    - Copy toàn bộ nội dung trong file scripts/schema.cql và paste vào terminal đó để tạo bảng.
    - Câu lệnh để kiểm tra dữ liệu trong bảng : USE traffic_keyspace;
                                                SELECT * FROM traffic_data LIMIT 10;
4. Chạy chương trình:
    - Mở 2 terminal để chạy cả 2 file producer.py và spark_processor.py (nói chung là chạy 2 file python)
5.Xem kết quả :
    -Truy cập: http://localhost:3000 (User/Pass: admin/admin).(nó yêu cầu đổi mk thì đổi hoặc skip cũng được)
    -Cài đặt Plugin Cassandra Data Source.(ở cột bên trái Administrations -> plugin and data -> plugin -> xong tìm cái Apache Casssandra -> install)
    -Kết nối Database:(ở giao diện grafana tìm ở cột bên trái Connections -> datasource -> add new datasource)
        +Name : TrafficData
        +Host: host.docker.internal:9042.
        +key_space : traffic_keyspace
        +Consistency : ONE
        +những cái còn lại kệ ---> save and test

    -Import Dashboard :(cột trái tìm dashboard -> +Add visualization -> chỗ select data source thì chọn cái datasource vừa tạo ở trên) -> cột phải ngay dưới visualization tìm và đổi thành geomap -> cấu hình map (trong video)