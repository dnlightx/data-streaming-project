from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
import uuid

default_args = {
'owner': 'light',
'strart_date': datetime(2026, 3, 8, 15, 00)}

def get_data():
    import requests
    
    response = requests.get("https://randomuser.me/api/")
    response = response.json()
    response = response["results"][0]
    # print(response)
    return response

def format_data(response):
    data = {}
    location = response['location']
    data['id'] = uuid.uuid4()
    data['first_name'] = response['name']['first']
    data['last_name'] = response['name']['last']
    data['gender'] = response['gender']
    data['addresponses'] = f"{str(location['street']['number'])} {location['street']['name']}, " \
                      f"{location['city']}, {location['state']}, {location['country']}"
    data['post_code'] = location['postcode']
    data['email'] = response['email']
    data['username'] = response['login']['username']
    data['dob'] = response['dob']['date']
    data['registered_date'] = response['registered']['date']
    data['phone'] = response['phone']
    data['picture'] = response['picture']['medium']
    return data    


def stream_data():
    import json
    response = get_data()
    response = format_data(response)
    print(json.dumps(response, indent=3))


# with DAG('user_automation',
#     default_args=default_args,
#     schedule_interval='@daily',
#     catchup=False) as dag:

#     streaming_task = PythonOperator(
#         task_id='stream_data_from_api',
#         python_callable=stream_data
#         ) 

