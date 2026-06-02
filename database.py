import psycopg2
from psycopg2 import extras
import random
import string
import threading

class PostgreSQLDatabase:
    """
    Kết nối tới cơ sở dữ liệu PostgreSQL thực tế đang chạy trên Docker.
    Tự động khởi tạo và sinh 100,000 mappings nếu chưa có.
    """
    DB_SIZE = 100000

    def __init__(self):
        # Thông tin kết nối khớp với file docker-compose.yml
        self.conn = psycopg2.connect(
            host="localhost",
            database="url_shortener",
            user="admin",
            password="secretpassword",
            port="5432"
        )
        # Bật chế độ tự động commit để tránh bị treo transaction khi đa luồng
        self.conn.autocommit = True
        self.cursor = self.conn.cursor()
        # psycopg2 cursor không thread-safe; dùng lock để serialize thao tác DB.
        self._lock = threading.Lock()
        self._init_db()

    def _init_db(self):
        """Khởi tạo bảng và kiểm tra dữ liệu."""
        with self._lock:
            # Tạo bảng nếu chưa tồn tại
            self.cursor.execute('''
                CREATE TABLE IF NOT EXISTS urls (
                    short_url VARCHAR(20) PRIMARY KEY,
                    long_url TEXT NOT NULL
                );
            ''')

            # Kiểm tra xem đã có đủ 100K data chưa
            self.cursor.execute('SELECT COUNT(*) FROM urls;')
            count = self.cursor.fetchone()[0]

        if count < self.DB_SIZE:
            print("[Docker-DB] Đang làm sạch và sinh lại 100K mappings vào Docker (chỉ chạy lần đầu)...")
            with self._lock:
                self.cursor.execute('TRUNCATE TABLE urls;')
            self._generate_data()
        else:
            print(f"[Docker-DB] Sẵn sàng! Đã có sẵn {count:,} URL mappings trong Docker Postgres.")

    def _generate_data(self):
        """Sinh 100K mappings và ghi vào Postgres theo dạng Bulk Insert để tối ưu tốc độ."""
        domains = [
            "https://example.com", "https://github.com",
            "https://docs.python.org", "https://stackoverflow.com",
            "https://wikipedia.org", "https://youtube.com",
        ]
        
        batch_data = []
        for i in range(self.DB_SIZE):
            short = f"s{i:06d}"
            suffix = ''.join(random.choices(string.ascii_lowercase + string.digits, k=20))
            domain = domains[i % len(domains)]
            long_url = f"{domain}/page/{suffix}"
            batch_data.append((short, long_url))

        # Sử dụng execute_values để thực hiện bulk insert siêu tốc vào Postgres
        query = "INSERT INTO urls (short_url, long_url) VALUES %s"
        with self._lock:
            extras.execute_values(self.cursor, query, batch_data)
        print(f"[Docker-DB] Đã nạp thành công {self.DB_SIZE:,} records vào Docker.")

    def get(self, key: str):
        """Đọc dữ liệu từ DB (Mô phỏng Cache Miss)"""
        with self._lock:
            self.cursor.execute('SELECT long_url FROM urls WHERE short_url = %s;', (key,))
            result = self.cursor.fetchone()
        return result[0] if result else None

    def put(self, key: str, value: str):
        """Cập nhật dữ liệu (Khi có event Update khiến các Node khác phải Gossip để xóa cache)"""
        query = """
            INSERT INTO urls (short_url, long_url) VALUES (%s, %s)
            ON CONFLICT (short_url) DO UPDATE SET long_url = EXCLUDED.long_url;
        """
        with self._lock:
            self.cursor.execute(query, (key, value))

    def delete(self, key: str):
        """Xóa một mapping khỏi DB và trả về True nếu có bản ghi bị xóa."""
        with self._lock:
            self.cursor.execute('DELETE FROM urls WHERE short_url = %s;', (key,))
            return self.cursor.rowcount > 0

    def all_keys(self):
        """Lấy danh sách các keys để bộ sinh tải (Load Generator) lấy mẫu ngẫu nhiên"""
        with self._lock:
            self.cursor.execute('SELECT short_url FROM urls;')
            return [row[0] for row in self.cursor.fetchall()]

    def size(self):
        """Trả về số record hiện có trong DB."""
        with self._lock:
            self.cursor.execute('SELECT COUNT(*) FROM urls;')
            return self.cursor.fetchone()[0]

    def close(self):
        """Đóng kết nối an toàn khi tắt app"""
        with self._lock:
            self.cursor.close()
            self.conn.close()


# Backward-compatibility: các module cũ vẫn import FakeDatabase.
FakeDatabase = PostgreSQLDatabase