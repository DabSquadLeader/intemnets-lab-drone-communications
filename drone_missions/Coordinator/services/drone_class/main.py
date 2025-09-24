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

PROCESS_NAME = b"COORDINATOR"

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

     Hello_msg = "/mnt/user-internal/missions-data-tmp/com.parrot.missions.samples.Coordinator/hello_pckt.txt"
     CSV_file = "/mnt/user-internal/missions-data-tmp/com.parrot.missions.samples.Coordinator/csv_file.csv"
     Path_data = "/mnt/user-internal/missions-data-tmp/com.parrot.missions.samples.Coordinator/telemetry_data.csv"

    
     drone = thedrone(
        "/dev/ttyUSB0",
        config.drone_config['baud_rate'],  
        "1", "Monitoring", "Coordinator", "0013A20040D5D6AF", 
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

