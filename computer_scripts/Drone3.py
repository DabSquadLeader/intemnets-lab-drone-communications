from Drone_class_ import Drone
import time
import sys

if __name__ == "__main__":
    
    drone = Drone(
        port="/dev/ttyUSB2", 
        baud_rate=9600, 
        drone_id=3, 
        mode="Monitoring", 
        drone_type="Router", 
        next_hop_address="0013A20040D5D3D7", 
        mode_switch_interval = 3000, 
        hello_interval=60, 
        max_packets=0)

    if drone.max_packets != 0:
        while not drone.stop_flag:
            time.sleep(1)
        sys.exit()
    else:
        while True:
            time.sleep(1)
