from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta
import os
import sqlite3
import openpyxl
import numpy as np
import pandas as pd
import plotly.express as px
from scipy.stats import zscore
from airflow.utils.dates import days_ago


# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
}

def check_files_existence():
    """
    Проверяет наличие файлов orders.csv и products.csv.
    Если хотя бы один файл отсутствует, выбрасывает ошибку.
    """
    files = ['/root/airflow/dags/project_user_actions/DZ_user_actions.csv']
    for file in files:
        if not os.path.exists(file):
            raise FileNotFoundError(f"Файл {file} не найден!")
    print("Все необходимые файлы найдены.")


def validate_user_action_file():
    """
    Проверяет структуру файла DZ_user_actions.csv:
    - Наличие всех обязательных столбцов.
    - Корректные типы данных.
    """
    required_columns = ['user_id', 'product_id', 'action', 'category', 'price', 'timestamp']
    

    try:
        # Чтение файла
        df = pd.read_csv('/root/airflow/dags/project_user_actions/DZ_user_actions.csv')

        df['action'] = df['action'].astype(object)
        df['category'] = df['category'].astype(object)
        df['timestamp'] = df['timestamp'].astype(object)
        
        # Проверка наличия всех обязательных столбцов
        missing_columns = [col for col in required_columns if col not in df.columns]
        if missing_columns:
            raise ValueError(f"Отсутствуют следующие столбцы в DZ_user_actions.csv: {missing_columns}")
        
        # Проверка типов данных
        type_checks = {
            'user_id': 'int64',
            'product_id': 'int64',
            'action': 'object',
            'category': 'object',
            'price': 'float64',
            'timestamp': 'object'  
        }
        for col, dtype in type_checks.items():
            if df[col].dtype != dtype:
                raise TypeError(f"Некорректный тип данных для столбца {col}. Ожидается {dtype}, но получено {df[col].dtype}")
        
        print("DZ_user_actions.csv успешно прошел проверку.")
    except Exception as e:
        raise ValueError(f"Ошибка при проверке файла DZ_user_actions.csv: {e}")


def load_data_to_sqlite():
    """
    Загружает данные из DZ_user_actions.csv в базу данных SQLite.
    """
    try:
        # Подключение к базе данных
        conn = sqlite3.connect('/root/airflow/dags/project_user_actions/result_analyst/sales.db')
        cursor = conn.cursor()
        
        # Создание таблиц, если они не существуют
        cursor.execute('''
        CREATE TABLE IF NOT EXISTS DZ_user_actions (
            user_id INTEGER,
            product_id INTEGER,
            action TEXT,
            category TEXT,
            price REAL,
            timestamp TEXT
        )
        ''')
               
        # Чтение и загрузка данных из DZ_user_actions.csv
        df_user_actions = pd.read_csv('/root/airflow/dags/project_user_actions/DZ_user_actions.csv')
        df_user_actions.to_sql('DZ_user_actions', conn, if_exists='append', index=False)
        print("Данные из DZ_user_actions.csv успешно загружены в таблицу DZ_user_actions.")
        

        
        # Сохранение изменений и закрытие соединения
        conn.commit()
        conn.close()
    except Exception as e:
        raise ValueError(f"Ошибка при загрузке данных в SQLite: {e}")


def validate_loaded_data():
    """
    Проверяет качество данных после загрузки в SQLite.
    Включает проверки на количество строк, дубликаты, пропущенные значения и диапазоны значений.
    """
    try:
        # Подключение к базе данных
        conn = sqlite3.connect('/root/airflow/dags/project_user_actions/result_analyst/sales.db')
        cursor = conn.cursor()

        # 1. Проверка количества строк
        def check_row_count(table_name, csv_file):
            # Число строк в таблице SQLite
            cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
            db_row_count = cursor.fetchone()[0]

            # Число строк в CSV-файле
            df_csv = pd.read_csv(csv_file)
            csv_row_count = len(df_csv)

            if db_row_count != csv_row_count:
                raise ValueError(f"Несоответствие количества строк в {table_name}. В CSV: {csv_row_count}, в DB: {db_row_count}")

        check_row_count('DZ_user_actions', '/root/airflow/dags/project_user_actions/DZ_user_actions.csv')

        print("Проверка количества строк успешно пройдена.")

        '''
        # 2. Проверка на наличие дубликатов
        def check_duplicates(table_name, primary_key):
            cursor.execute(f"SELECT {primary_key}, COUNT(*) FROM {table_name} GROUP BY {primary_key} HAVING COUNT(*) > 1")
            duplicates = cursor.fetchall()
            if duplicates:
                raise ValueError(f"Обнаружены дубликаты в {table_name}: {duplicates}")

        check_duplicates('DZ_user_actions', 'user_id')

        print("Проверка на дубликаты успешно пройдена.")
        
        '''

        # 3. Проверка на пропущенные значения
        def check_missing_values(table_name, columns):
            for column in columns:
                cursor.execute(f"SELECT COUNT(*) FROM {table_name} WHERE {column} IS NULL")
                missing_count = cursor.fetchone()[0]
                if missing_count > 0:
                    raise ValueError(f"Обнаружены пропущенные значения в столбце {column} таблицы {table_name}")

        check_missing_values('DZ_user_actions', ['user_id', 'product_id', 'action', 'category', 'price', 'timestamp'])
    

        print("Проверка на пропущенные значения успешно пройдена.")

        # 4. Проверка диапазона значений
        def check_value_ranges(table_name, checks):
            for column, min_val, max_val in checks:
                cursor.execute(f"SELECT COUNT(*) FROM {table_name} WHERE {column} < ? OR {column} > ?", (min_val, max_val))
                invalid_count = cursor.fetchone()[0]
                if invalid_count > 0:
                    raise ValueError(f"Обнаружены некорректные значения в столбце {column} таблицы {table_name}")

        DZ_user_actions_checks = [('price', 0, 1000)]

        check_value_ranges('DZ_user_actions', DZ_user_actions_checks)

        print("Проверка диапазона значений успешно пройдена.")

        print("Все проверки качества данных успешно завершены.")
    except Exception as e:
        raise ValueError(f"Ошибка при проверке качества данных: {e}")
    finally:
        conn.close()


def get_group_categories_by_revenue():
    """
    Вычисляет общую выручку для каждой категории товаров.
    """
    # Подключение к базе данных SQLite
    conn = sqlite3.connect('/root/airflow/dags/project_user_actions/result_analyst/sales.db')

    try:
        # SQL-запрос для получения топ-N товаров по выручке
        query = '''
            SELECT category, SUM(price) AS total_revenue
            FROM DZ_user_actions
            WHERE action = 'purchase' -- выбираем только покупки
            GROUP BY category
            ORDER BY total_revenue DESC;
            
        '''

        # Выполнение запроса с использованием параметра top_n
        results = pd.read_sql(query, conn)

        # Возвращаем результаты в виде DataFrame
        return results

    finally:
        # Закрытие соединения с базой данных независимо от того, были ли ошибки
        conn.close()


def get_conversion():
    """
    Конверсия по действиям.
    """
    # Подключение к базе данных SQLite
    conn = sqlite3.connect('/root/airflow/dags/project_user_actions/result_analyst/sales.db')

    try:
        # SQL-запрос для получения топ-N товаров по выручке
        query = '''
            WITH step1 AS (
                SELECT DISTINCT user_id, product_id
                FROM DZ_user_actions
                WHERE action = 'view'
            ),
            step2 AS (
                SELECT DISTINCT user_id, product_id
                FROM DZ_user_actions
                WHERE action = 'add_to_cart'
            ),
            step3 AS (
                SELECT DISTINCT user_id, product_id
                FROM DZ_user_actions
                WHERE action = 'purchase'
            )
            SELECT COUNT(step1.user_id) as total_views,
                COUNT(step2.user_id) as added_to_cart,
                COUNT(step3.user_id) as purchases,
                ROUND(CAST(COUNT(step2.user_id) AS REAL) / NULLIF(CAST(COUNT(step1.user_id) AS REAL), 0) * 100, 2) AS conversion_rate_view_to_add,
                ROUND(CAST(COUNT(step3.user_id) AS REAL) / NULLIF(CAST(COUNT(step2.user_id) AS REAL), 0) * 100, 2) AS conversion_rate_cart_to_purchase,
                ROUND(CAST(COUNT(step3.user_id) AS REAL) / NULLIF(CAST(COUNT(step1.user_id) AS REAL), 0) * 100, 2) AS overall_conversion_rate
            FROM step1
            LEFT JOIN step2 ON step1.user_id = step2.user_id AND step1.product_id = step2.product_id
            LEFT JOIN step3 ON step2.user_id = step3.user_id AND step2.product_id = step3.product_id
            
        '''

        # Выполнение запроса с использованием параметра top_n
        results = pd.read_sql(query, conn)

        # Возвращаем результаты в виде DataFrame
        return results

    finally:
        # Закрытие соединения с базой данных независимо от того, были ли ошибки
        conn.close()

def save_all_analysis_to_excel():
    """
    Сохраняет результаты всех аналитических функций в один файл Excel на разные листы.
    """
    # Шаг 1: Выполнение всех аналитических функций
    group_categories = get_group_categories_by_revenue()  # Объем выручки по категориям
    conversion = get_conversion()  # Сегментация заказов
    

    # Шаг 2: Создание файла Excel
    with pd.ExcelWriter('/root/airflow/dags/project_user_actions/result_analyst/analytics_results.xlsx', engine='openpyxl') as writer:
        # Запись каждого DataFrame на отдельный лист
        group_categories.to_excel(writer, sheet_name='Group categories', startrow=1, startcol=1, index=False)
        conversion.to_excel(writer, sheet_name='Conversion', startrow=1, startcol=1, index=False)
       

    print("Все аналитические данные успешно сохранены в analytics_results.xlsx")


def popular_category():
    """
    Строит интерактивный график, показывающий распределение популярности товаров по категориям и сохраняет его в HTML-файл.
    """
    # Подключение к базе данных SQLite
    conn = sqlite3.connect('/root/airflow/dags/project_user_actions/result_analyst/sales.db')
    
    try:
        # Извлечение данных о месячной выручке по категориям
        query = '''
            SELECT
                strftime('%Y-%m', timestamp) AS month,      -- Месяц заказа в формате YYYY-MM 
                category,                                    -- Категория товара
                COUNT(*) AS actions_count                   -- Количество действий в месяце
            FROM DZ_user_actions                           -- Источник данных — таблица DZ_user_actions
            GROUP BY category, month                       -- Группировка данных по категории И месяцу
            ORDER BY category ASC, month DESC              -- Сортировка результатов по категории и месяцу
        '''
        
        df = pd.read_sql_query(query, conn)               # Выполнение SQL-запроса и сохранение результатов в DataFrame
        
        if len(df) > 0:
            # Создание интерактивного графика с разбивкой по категориям
            fig = px.line(
                df,                                       # Данные для графика
                x='month',                                # Дата на оси X
                y='actions_count',                        # Число действий на оси Y
                color='category',                         # Линии разных цветов для каждой категории
                title='Распределение товаров по категориям', # Название графика
                labels={'category': 'Категория',           # Метки осей и легенды
                        'actions_count': 'Число действий',
                        'month':'Месяцы'},
                template='simple_white'                   # Светлая тема для графика
            )

            # Настройки внешнего вида графика
            fig.update_layout(
                xaxis_title="Месяц",                      # Название оси X
                yaxis_title="Действия",                   # Название оси Y
                font=dict(size=14),                       # Размер шрифта
                hovermode='x unified',                    # Объединённое отображение данных при наведении курсора
                legend_title="Категории"                 # Заголовок легенды
            )

            # Сохраняем график в HTML-файл
            output_file = '/root/airflow/dags/project_user_actions/result_analyst/popular_category.html'
            fig.write_html(output_file)
            print(f"График успешно сохранён в {output_file}")
        else:
            print("Нет данных для построения графика.")
    except Exception as e:
        print(f"Произошла ошибка: {e}")
    finally:
        conn.close()                                     




# Создание DAG
dag = DAG(
    'user_action_and_loading_dag',
    default_args=default_args,
    description='DAG для проверки и загрузки данных в SQLite',
    schedule_interval=None,  # Пайплайн не будет запускаться по расписанию
    start_date=days_ago(1),  # Начальная дата запуска
    catchup=False,  # Не выполнять пропущенные запуски
)

# Task 1: Проверка наличия файлов
check_files_task = PythonOperator(
    task_id='check_files_existence',
    python_callable=check_files_existence,
    dag=dag,
)

# Task 2: Проверка структуры файла DZ_user_actions.csv
validate_user_action_task = PythonOperator(
    task_id='validate_user_action_file',
    python_callable=validate_user_action_file,
    dag=dag,
)

# Task 3: Загрузка данных в SQLite
load_data_task = PythonOperator(
    task_id='load_data_to_sqlite',
    python_callable=load_data_to_sqlite,
    dag=dag,
)

# Task 4: Проверка качества загруженных данных
validate_loaded_data_task = PythonOperator(
    task_id='validate_loaded_data',
    python_callable=validate_loaded_data,
    dag=dag,
)

# Task 5: Выручка по категориям товаров
get_group_categories_by_revenue_task = PythonOperator(
    task_id='get_group_categories_by_revenue',
    python_callable=get_group_categories_by_revenue,
    dag=dag,
)

# Task 6: Конверсия по действиям
get_conversion_task = PythonOperator(
    task_id='get_conversion',
    python_callable=get_conversion,
    dag=dag,
)

# Task 7: Сохранение данных в Excel
save_all_analysis_to_excel_task = PythonOperator(
    task_id='save_all_analysis_to_excel',
    python_callable=save_all_analysis_to_excel,
    dag=dag,
)

# Task 8: Построение и сохренение графика в HTML-файл
popular_category_task = PythonOperator(
    task_id='popular_category',
    python_callable=popular_category,
    dag=dag,
)

check_files_task >> validate_user_action_task >> load_data_task >> validate_loaded_data_task \
>> [get_group_categories_by_revenue_task, get_conversion_task] \
>> save_all_analysis_to_excel_task >> popular_category_task

