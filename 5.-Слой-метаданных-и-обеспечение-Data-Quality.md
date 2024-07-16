## 5. Слой метаданных и обеспечение Data Quality.
5.1. Концепция обеспеченлия Data Quality.
5.2. Стурктура таблиц слоя метаданных.
5.3. Обеспечение процесса Data Quality в DAG fetch_data_dag.  
В контексте Airflow и DAG fetch_data_dag, фрагменты кода, относящиеся к Data Quality, включают процессы, которые обеспечивают корректность и целостность данных, а также контроль за состоянием и результатами выполнения задач.
Вот основные фрагменты кода, относящиеся к Data Quality, и их описание:  
5.3.1. Логирование статуса загрузки:  
`# Функция для логирования статуса загрузки
def log_load_status(conn, load_id, status, message=None):
    cur = conn.cursor()
    # Вставка записи о статусе загрузки в таблицу load_status
    cur.execute("""
        INSERT INTO load_status (load_id, status_time, status, message)
        VALUES (%s, %s, %s, %s)
    """, (load_id, datetime.now(), status, message))
    conn.commit()
    cur.close()
`
Эта функция записывает статус выполнения задачи в таблицу load_status в базе данных. Это позволяет отслеживать состояния различных этапов выполнения задачи, что помогает в мониторинге и диагностике проблем. Включает такие статусы, как fetching, completed, failed.  
5.3.2. Начало и завершение загрузки:
`# Функция для начала загрузки
def start_load(dag_id, task_id):
    # Подключение к базе данных и открытие курсора
    conn = connect_to_db()
    cur = conn.cursor()
    # Вставка записи о начале загрузки в таблицу load_history и получение идентификатора загрузки
    cur.execute("""
        INSERT INTO load_history (dag_id, task_id, start_time, status)
        VALUES (%s, %s, %s, %s) RETURNING load_id
    """, (dag_id, task_id, datetime.now(), 'in_progress'))
    load_id = cur.fetchone()[0]
    conn.commit()
    cur.close()
    # Возврат соединения и идентификатора загрузки
    return conn, load_id

# Функция для завершения загрузки
def end_load(conn, load_id, status, row_count=None, error_message=None):
    cur = conn.cursor()
    # Обновление записи о загрузке в таблице load_history
    cur.execute("""
        UPDATE load_history
        SET end_time = %s, status = %s, row_count = %s, error_message = %s
        WHERE load_id = %s
    """, (datetime.now(), status, row_count, error_message, load_id))
    conn.commit()
    cur.close()
    conn.close()
`
Эти функции логируют начало и завершение процесса загрузки данных в таблицу load_history. Это позволяет отслеживать время выполнения задач, количество обработанных строк, статус выполнения и возможные ошибки. Эти данные важны для анализа и оптимизации процессов ETL (Extract, Transform, Load).  
5.3.2. Обработка ошибок и отправка уведомлений:
`except Exception as e:
    log_load_status(conn, load_id, 'failed', str(e))
    end_load(conn, load_id, 'failed', error_message=str(e))
    # Отправка email при ошибке
    send_email(
        to='admin@example.com',
        subject='Fetch Data DAG Failed',
        html_content=f'Error: {str(e)}'
    )
    logging.error(f"Error occurred: {str(e)}")
    raise
`
Этот фрагмент кода обрабатывает ошибки, возникающие в процессе выполнения задачи. В случае ошибки статус загрузки обновляется до failed, записывается сообщение об ошибке, и отправляется уведомление по электронной почте администратору. Это важно для быстрого реагирования на проблемы и минимизации простоев.  
Эти элементы кода обеспечивают контроль за процессом получения и загрузки данных, их состоянием и качеством, а также предоставляют средства для быстрого обнаружения и реагирования на ошибки.  









