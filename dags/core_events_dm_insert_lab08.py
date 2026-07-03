from datetime import datetime, timedelta
from airflow.operators.empty import EmptyOperator
import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from clickhouse_driver import Client

DEFAULT_ARGS = {
   'owner': 'pa',
   'start_date': pendulum.datetime(2025, 11, 14, 0, 0, tz='Europe/Moscow'),
   'retries': 2
}

@dag(
   dag_id='core_events_dm_insert_lab08',
   default_args=DEFAULT_ARGS,
   schedule="0 6 * * *",
   catchup=True
)
def core_events_dm():
   @task
   def start():
      start = EmptyOperator(task_id='start')

   @task
   def insert_joined_tables():
      client = Client(
            host=os.getenv('CLICKHOUSE_HOST'),
            port=int(os.getenv('CLICKHOUSE_PORT', 8123)),
            username=os.getenv('CLICKHOUSE_USER'),
            password=os.getenv('CLICKHOUSE_PASSWORD'),
            database=os.getenv('CLICKHOUSE_DATABASE')
      )
      #принудительно удаляем дубли
      client.execute("OPTIMIZE TABLE core_browser_events FINAL;")
      client.execute("OPTIMIZE TABLE core_geo_events FINAL;")
      client.execute("OPTIMIZE TABLE core_device_events FINAL;")
      client.execute("OPTIMIZE TABLE core_location_events FINAL;")

      context = get_current_context()
      now, start, end = context["logical_date"], context["data_interval_start"], context["data_interval_end"]
      print('print now, start, end: ', now, start, end)

      # Преобразуем now в строку, понятную ClickHouse
      now_str = now.strftime("%Y%m%d")
      print('now_str', now_str)
      #пересчитывает за прошедший день по расписанию, потом удаляем дубли
      query = f"""
      INSERT INTO core_events_dm
        select 
	b.click_id click_id,     
	b.event_id event_id,
	toDateTime64(event_timestamp, 6) event_timestamp,  
	toStartOfHour(toDateTime64(event_timestamp, 6))event_timestamp_hour, 
	event_type,       
	browser_name,     
	browser_language, 
	browser_user_agent,
	page_url,         
	page_url_path,    
	referer_url,      
	referer_medium,   
	utm_medium,       
	utm_source,       
	utm_content,      
	utm_campaign,     
	geo_country,      
	geo_timezone,     
	geo_region_name,  
	ip_address,       
	geo_latitude,     
	geo_longitude,    
	device_type,      
	device_is_mobile, 
	user_custom_id,   
	user_domain_id,   
	os,               
	os_name,          
	os_timezone  
	    from (select * from core_browser_events where P1day = '{now_str}')  b
		left join (select * from core_location_events where P1day  = '{now_str}') l 
			on b.event_id = l.event_id
		left join (select * from core_geo_events where P1day = '{now_str}') g 
			on b.click_id = g.click_id
		left join (select * from core_device_events where P1day = '{now_str}') d 
			on b.click_id = d.click_id

        """
      client.execute(query)
      client.execute("OPTIMIZE TABLE core_events_dm_test FINAL;")

      print('print insert OK')

   @task
   def finish():
      finish = EmptyOperator(task_id='finish')

   st = start() 
   join_insert = insert_joined_tables()
   end = finish()

   st >> join_insert >> end

actual_dag = core_events_dm()
