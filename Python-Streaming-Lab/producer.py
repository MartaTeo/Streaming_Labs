"""
producer.py
----------------
This file contains the logic for a Producer that simulates a real-time data
stream by reading events from a CSV file and sending them one by one into a queue.

"""

import csv
import time
import random
from queue import Queue
from turtle import delay

class CSVProducer:
    def __init__(self, csv_path, q, delay=1.0):
        """
        PARAMETERS:
        - csv_path : path to the CSV file (str)
        - q        : queue acting as our 'topic'
        - delay    : time to wait between sending each row (float)

       TODO : Implement the __init__ method to initialize the producer.
       """
        self.csv_path = csv_path
        self.q = q
        self.delay = delay

    def start(self):
        """
        This method should:
        1. Open the CSV file.
        2. Loop through each row 
        3. Print the row being sent.
        4. Push it into the queue 
        5. Sleep for 'delay' seconds to simulate streaming.

        TODO:
        - Implement the streaming behavior.
        - Optional: Add random jitter to simulate irregular network delays.
        """

        with open(self.csv_path, newline="", encoding="utf-8") as csv_file:
            for row in csv.DictReader(csv_file):
                print("Sent: ", row)
                self.q.put(row)
                time.sleep(self.delay)
      


# Debugging test

if __name__ == "__main__":
    """
    Run this file alone to test your producer.

    Expected behavior:
    - It should print rows from the CSV file every 'delay' seconds.
    """
    q = Queue()
    producer = CSVProducer("transactions.csv", q, delay=1.0)
    producer.start()
   
