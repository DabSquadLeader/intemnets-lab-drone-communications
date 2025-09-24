import time
import sys
import os
# import yaml
sys.path.append(os.path.dirname(os.path.abspath(__file__)))
Drone_module = __import__('Drone_class')
thedrone = Drone_module.Drone
import config
import time
import asyncio
import logging
import signal
import ulog

PROCESS_NAME = b"ROUTER1"

async def service_main():
  
    # Initialisation code
     ulog.setup_logging(PROCESS_NAME)
     logger = logging.getLogger("main")

     run = True
     def sig_handler(*_):
         nonlocal run
         run = False

     loop = asyncio.get_running_loop()
     loop.add_signal_handler(signal.SIGTERM, sig_handler)

     Hello_msg = "/mnt/user-internal/missions-data-tmp/com.parrot.missions.samples.Router1/hello_pckt1.txt"
     CSV_file = "/mnt/user-internal/missions-data-tmp/com.parrot.missions.samples.Router1/csv_file1.csv"
     Path_data = "/mnt/user-internal/missions-data-tmp/com.parrot.missions.samples.Router1/telemetry_data1.csv"

    #  drone = thedrone("/dev/ttyUSB0", 9600, "1", "Updating", "Coordinator", "0013A20040D5D6AF", 60, 10, 10, Hello_msg, CSV_file, Path_data, MONITORING_PACKET_TYPE = 1.0, UPDATING_PACKET_TYPE = 2.0, HELLO_PACKET_TYPE = 3.0, random_sleep_min = 1, random_sleep_max = 5, sleep_1_interval = 1, sleep_5_interval = 5, sleep_05_interval = 0.5)
    
     drone = thedrone(
        "/dev/ttyUSB0",
        config.drone_config['baud_rate'],  
        "2", "Monitoring", "Router", "0013A20040E8E6A0", 
        config.drone_config['mode_switching_time'], 
        config.drone_config['hello_interval'], 
        config.drone_config['token_timeout'], 
        Hello_msg, CSV_file, Path_data, 
        MONITORING_PACKET_TYPE=config.drone_config['monitoring_packet_type'], 
        UPDATING_PACKET_TYPE=config.drone_config['updating_packet_type'], 
        HELLO_PACKET_TYPE=config.drone_config['hello_packet_type'], 
        msg_send_random_min_sec=config.drone_config['msg_send_random_min_sec'], 
        msg_send_random_max_sec=config.drone_config['msg_send_random_max_sec'], 
        waiting_msg_print_interval_sec=config.drone_config['waiting_msg_print_interval_sec'], 
        neighbor_inactivity_check_interval_sec=config.drone_config['neighbor_inactivity_check_interval_sec'], 
        post_receive_process_interval_sec=config.drone_config['post_receive_process_interval_sec']
    )

     while True:
         time.sleep(1)    
     return 0

def main():
     asyncio.run(service_main())


