from airflow.sdk import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk.bases.sensor import PokeReturnValue
#from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import  PostgresHook
from datetime import datetime

# fetch x_com value = fake_user from is_api_available()
# def _extract_user(ti):

#     #xcom is used to share the data between the tasks

#     #pulling xcom value from is_api_avilable task (from the airflow metadata database)
#     #fake_user = ti.xcom_pull(task_ids="is_api_available")
#     #print(fake_user)

#     import requests

#     #request fake api
#     response = requests.get("https://raw.githubusercontent.com/marclamberti/datasets/refs/heads/main/fakeuser.json")
#     fake_user = response.json()

#     return {
#         'id': fake_user['id'],
#         'first_name': fake_user['personalInfo']['firstName'],
#         'last_name': fake_user['personalInfo']['lastName'],
#         'email': fake_user['personalInfo']['email']
#     }

@dag
def user_processing():
    #create postgres table
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="postgres",
        sql="""
        CREATE TABLE IF NOT EXISTS users (
            id INT PRIMARY KEY,
            first_name VARCHAR(255),
            last_name VARCHAR(255),
            email VARCHAR(255),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP )
"""
)
    #check for api avaialability using sensor operator
    @task.sensor(poke_interval=30,timeout=300)
    def is_api_available() -> PokeReturnValue:
        import requests

        #request fake api
        response = requests.get("https://raw.githubusercontent.com/marclamberti/datasets/refs/heads/main/fakeuser.json")
        print(response.status_code)

        #if 200, get the json
        if response.status_code == 200:
            condition = True 
            fake_user = response.json()

        #wait for 30 seconds and check again
        else:
            condition = False
            fake_user = None

        #fake_user is stored in airflow metadata database
        return PokeReturnValue(is_done=condition,xcom_value=fake_user)
    

    # extract_user = PythonOperator(
    #     task_id="extract_user",
    #     python_callable=_extract_user
    # )
    
    #fetch x_com value = fake_user from is_api_available()
    @task
    def extract_user(fake_user):

        if not fake_user:
            return None
        
        else:
    
            return {
                "id": fake_user["id"],
                "firstname": fake_user["personalInfo"]["firstName"],
                "lastname": fake_user["personalInfo"]["lastName"],
                "email": fake_user["personalInfo"]["email"]
        }

    #process the user data from extracted user and store it in csv of temp folder
    @task
    def process_user(user_info):
        import csv 

        # user_info = {
        #         "id": 1,
        #         "firstname": "John",
        #         "lastname": "Doe",
        #         "email": "john@google.com"
        # }
        user_info["created_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        with open("/tmp/user_info.csv",mode='w', newline="") as f:
            writer = csv.DictWriter(f, fieldnames=user_info.keys())
            writer.writeheader()
            writer.writerow(user_info)

    #store the userdata back in postgre users table
    @task 
    def store_user():
        hook = PostgresHook(postgres_conn_id="postgres")
        hook.copy_expert(
            sql="COPY users FROM STDIN WITH CSV HEADER",
            filename="/tmp/user_info.csv")
    
    #efine the dependencies
    process_user(extract_user(create_table >> is_api_available())) >> store_user()
    # fake_user = is_api_available()
    # user_info = extract_user(fake_user)
    # process_user(user_info)
    # store_user()

#call the function
user_processing()