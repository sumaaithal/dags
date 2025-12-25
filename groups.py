from airflow.sdk import dag, task, task_group

@dag
def group():

    @task
    def a():
        return 42

    @task_group
    def mygroup(val: int):

        @task(
                default_args={
                    'retries':2
                }
        )
        def b(my_val: int):
            print(my_val + 42)

        @task_group
        def mynested_taskgroup():
        
            @task(
                    default_args={
                        'retries':3
                    }
            )
            def c():
                print("c")

            c()

        b(val) >> mynested_taskgroup()

    val = a()
    mygroup(val)

group()