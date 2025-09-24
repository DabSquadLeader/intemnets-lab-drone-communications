# import pandas as pd
import numpy as np
from digi.xbee.devices import XBeeDevice, RemoteXBeeDevice
from digi.xbee.models.address import XBee64BitAddress
import time
import random
from datetime import datetime
import threading
import struct
import telemetry_binding
import math
import asyncio


class Drone:
    consumer = telemetry_binding.Consumer("/dev/shm")
    # Setup Sensors
    altitude = telemetry_binding.types.float32_t(0.0)
    drone_attitude_w = telemetry_binding.types.float32_t(0.0)
    drone_attitude_x = telemetry_binding.types.float32_t(0.0)
    drone_attitude_y = telemetry_binding.types.float32_t(0.0)
    drone_attitude_z = telemetry_binding.types.float32_t(0.0)
    ################ GPS ##################
    gps_latitude = telemetry_binding.types.float64_t(0.0)
    gps_longitude = telemetry_binding.types.float64_t(0.0)
    gps_altitude = telemetry_binding.types.float64_t(0.0)
    gps_satellites = telemetry_binding.types.int32_t(0)
    ############### Gimbal ################
    gimbal_attitude_w = telemetry_binding.types.float32_t(0.0)
    gimbal_attitude_x = telemetry_binding.types.float32_t(0.0)
    gimbal_attitude_y = telemetry_binding.types.float32_t(0.0)
    gimbal_attitude_z = telemetry_binding.types.float32_t(0.0)

    consumer.reg(altitude, "drone_controller.altitude_agl")
    consumer.reg(drone_attitude_w, "drone_controller.attitude_ned_q.w")
    consumer.reg(drone_attitude_x, "drone_controller.attitude_ned_q.x")
    consumer.reg(drone_attitude_y, "drone_controller.attitude_ned_q.y")
    consumer.reg(drone_attitude_z, "drone_controller.attitude_ned_q.z")
    consumer.reg(gps_latitude, "drone_controller.position_geo.latitude_north_deg")
    consumer.reg(gps_longitude, "drone_controller.position_geo.longitude_east_deg")
    consumer.reg(gps_altitude, "sensors_gps.location.altitude_amsl")
    consumer.reg(gps_satellites, "sensors_gps.extra.sat_used_count")
    consumer.reg(gimbal_attitude_w, "fcam@eis@video.view_ned_start_q.w")
    consumer.reg(gimbal_attitude_x, "fcam@eis@video.view_ned_start_q.x")
    consumer.reg(gimbal_attitude_y, "fcam@eis@video.view_ned_start_q.y")
    consumer.reg(gimbal_attitude_z, "fcam@eis@video.view_ned_start_q.z")
    consumer.regComplete()
    Path_data = ""
  

    def __init__(self, port, baud_rate, drone_id, mode, drone_type, next_hop_address, mode_switch_interval, hello_interval, token_timeout, Hello_msg, CSV_file, Path_data , MONITORING_PACKET_TYPE, UPDATING_PACKET_TYPE,  HELLO_PACKET_TYPE, msg_send_random_min_sec, msg_send_random_max_sec, waiting_msg_print_interval_sec, neighbor_inactivity_check_interval_sec,post_receive_process_interval_sec):
        """
        Initialize the Drone with a given port, baud rate, and device settings.
        """
        self.MONITORING_PACKET_TYPE = MONITORING_PACKET_TYPE
        self.UPDATING_PACKET_TYPE = UPDATING_PACKET_TYPE
        self.HELLO_PACKET_TYPE = HELLO_PACKET_TYPE
        self.Hello_msg = Hello_msg
        self.CSV_file = CSV_file
        self.Path_data = Path_data
        self.msg_send_random_min_sec = msg_send_random_min_sec
        self.msg_send_random_max_sec = msg_send_random_max_sec
        self.waiting_msg_print_interval_sec = waiting_msg_print_interval_sec
        self.neighbor_inactivity_check_interval_sec = neighbor_inactivity_check_interval_sec
        self.post_receive_process_interval_sec = post_receive_process_interval_sec
        self.mode = mode
        self.drone_type = drone_type
        self.xbee_radio = XBeeDevice(port, baud_rate)
        self.drone_id = drone_id
        self.xbee_radio.open()
        self.next_hop_address = next_hop_address
        self.neighbors = []  # List to store neighbor drone IDs
        self.knowledge = []  # K_i
        self.agreement = {}  # Dictionary to store A_i,j
        self.withheld_knowledge = {}  # Dictionary to store W_i,j
        self.mode_switch_interval = mode_switch_interval
        self.hello_interval = hello_interval
        self.create_csv ()

        threading.Thread(target=self.process_received_messages, daemon=True).start()
        threading.Thread(target=self.print_waiting_message, daemon=True).start()
        threading.Thread(target=self.send_broadcast_messages_randomly, daemon=True).start()
        threading.Thread(target=self.switch_mode_periodically, daemon=True).start()
        threading.Thread(target=self.send_hello_messages_5sec, daemon=True).start()
        threading.Thread(target=self.remove_inactive_neighbors, daemon=True).start()

        with open(self.Path_data, 'w') as file:
            file.write("Time,Altitude,Drone Roll,Drone Pitch,Drone Yaw,Gimbal Roll,Gimbal Pitch,Gimbal Yaw,GPS Latitude,GPS Longitude,GPS Altitude,GPS Satellites\n")

        if self.drone_type == "Coordinator":
            self.token_timeout = token_timeout
            self.token_received = False
            self.counter = 0  # Initialize counter
            self.token_timer = threading.Timer(self.token_timeout, self.generate_token)
            self.token_timer.start()

    def create_csv(self):
        """
        Create a CSV file with headers for storing Hello packet logs.
        """
        # Define the headers with spaces between them
        headers = ['Timestamp', 'Sender_ID', 'Drone_ID', 'Packet_Type']
        spaced_headers = ['{:<12}{:<12}{:<12}{:<12}'.format(*headers)]  
        with open(self.CSV_file, 'a') as f:
            f.write(' '.join(spaced_headers) + '\n')
            f.write (f"CSV file created for logging Hello packets: {self.CSV_file}")

    def log_hello_packet(self, sender_id, drone_id, packet_type, timestamp):
        """
        Log Hello packet information to a CSV file with spaced columns.
        """
        new_row = '{:<12}{:<12}{:<12}{:<12}'.format(timestamp, 
                                                f"{sender_id:.1f}", 
                                                drone_id, 
                                                f"{packet_type:.1f}")   
        # Append the new row to the CSV file
        with open(self.CSV_file, 'a') as f:
            f.write(new_row + '\n')
            f.write("logged Hello packet to csv: {new_row}   ")
        
    def remove_inactive_neighbors(self):
        """
        Continuously check if any neighbors have not sent a Hello packet in the last 60 seconds.
        If so, remove them from the neighbors list.
        """
        while True:
            current_time = datetime.now()
            to_remove = [] 
            # Check all neighbors and their last Hello packet timestamps
            for neighbor, last_time in self.withheld_knowledge.items():
                # Calculate the time difference in seconds
                time_difference = (current_time - datetime.strptime(last_time, "%S")).total_seconds()
                # If more than 60 seconds have passed, mark the neighbor for removal
                if time_difference > 60:
                    to_remove.append(neighbor)       
            # Remove all inactive neighbors
            for neighbor in to_remove:
                self.neighbors.remove(neighbor)
                del self.withheld_knowledge[neighbor]  # Remove from withheld knowledge as well
                with open(self.CSV_file, 'a') as f:
                    f.write(f"Neighbor {neighbor} removed due to inactivity.  \n")
                # print(f"Neighbor {neighbor} removed due to inactivity.")      
            time.sleep(self.neighbor_inactivity_check_interval_sec)  # Check every 5 seconds

    def generate_token(self):
        if self.mode == "Updating":
            with open(self.Hello_msg, 'a') as file:
                file.write("Timeout: no data received  \n")
            self.counter = 0
            # Send data again after timeout
            float_data1 = float(self.drone_id)
            float_data2 = self.UPDATING_PACKET_TYPE  # Packet type: Updating
            float_data3 = self.altitude  # Example data
            self.transmit_to_next_hop(float_data1, float_data2, float_data3)
        self.token_timer = threading.Timer(self.token_timeout, self.generate_token)
        self.token_timer.start()

    def transmit_to_next_hop(self, data1, data2, data3):
        try:
            # Convert three floats to bytes
            data_bytes = struct.pack(">fff", data1, data2, data3)
            next_hop = RemoteXBeeDevice(self.xbee_radio, XBee64BitAddress.from_hex_string(self.next_hop_address))
            self.xbee_radio.send_data(next_hop, data_bytes)
            with open(self.Hello_msg, 'a') as file:
                file.write(f"Data sent to next_hop: data1:{data1}, data2:{data2}, data3:{data3}  \n")
        except Exception as e:
            with open(self.Hello_msg, 'a') as file:
                file.write(f"Error in transmitting to next hop: {e}")

    def transmit_broadcast(self, data1, data2, data3):
        """
        Broadcast a message to all devices in the XBee network.
        Includes a timestamp in the printed message for verification.
        """
        current_time = datetime.now().strftime("%S")
        float_data1 = float(self.drone_id)
        float_data2 = self.MONITORING_PACKET_TYPE  # Packet type: Monitoring
        float_data3 = self.altitude       
        with open(self.Hello_msg, 'a') as broadfile:#new
            broadfile.write(f"{current_time} - Broadcasting message from {self.drone_id}: '{float_data1, float_data2, float_data3}'  \n")
            broadcast_device = RemoteXBeeDevice(self.xbee_radio, XBee64BitAddress.BROADCAST_ADDRESS)
            data_bytes = struct.pack(">fff", data1, data2, data3)
            self.xbee_radio.send_data_async(broadcast_device, data_bytes)

    def transmit_hello(self):
        """
        Broadcast a hello message to all devices in the XBee network.
        Includes a timestamp in the printed message for verification.
        """       
        current_time = datetime.now().strftime("%S")
        float_data1 = float(self.drone_id)
        float_data2 = self.HELLO_PACKET_TYPE  # Packet type: Hello
        with open(self.Hello_msg, 'a') as broadfile:
            broadfile.write(f"{current_time} - Hello from {self.drone_id}: '{float_data1, float_data2}'  \n")
            broadcast_device = RemoteXBeeDevice(self.xbee_radio, XBee64BitAddress.BROADCAST_ADDRESS)
            data_bytes = struct.pack(">ff", float_data1, float_data2)  # Pack only two floats
            self.xbee_radio.send_data_async(broadcast_device, data_bytes)
            

    def process_received_messages(self):
        """
        Continuously process and print any received messages.
        Includes a timestamp in the printed message for verification.
        """
        while True:
            try:
                message = self.xbee_radio.read_data(1)
                if message is not None:
                    # Ensure that the received data is at least 12 bytes long
                    if len(message.data) <= 12:
                        source_address = message.remote_device.get_64bit_addr()
                        received_data = struct.unpack(">ff", message.data[:8])
                        packet_type = received_data[1]  # 2nd float is the packet type
                        current_time = datetime.now().strftime("%S")
                        self.get_telemetry(self.consumer, self.drone_attitude_x, self.drone_attitude_y, self.drone_attitude_z, self.drone_attitude_w, self.gimbal_attitude_x, self.gimbal_attitude_y, self.gimbal_attitude_z, self.gimbal_attitude_w,self.gps_latitude, self.gps_longitude, self.gps_altitude, self.gps_satellites, self.altitude, current_time)

                        if packet_type == self.HELLO_PACKET_TYPE:  # Hello packet
                            with open(self.Hello_msg, 'a') as file:
                                file.write(f"{current_time} - Hello packet received from {source_address} {self.drone_id}: {received_data[0]}, {received_data[1]}   \n")
                            print(f"{current_time} - Hello packet received from {source_address} {self.drone_id}: {received_data[0]}, {received_data[1]}")
                            # Add sender to neighbors if not already present
                            if str(received_data[0]) not in self.neighbors:  
                                self.neighbors.append(str(received_data[0]))
                                self.withheld_knowledge[str(received_data[0])] = current_time
                                with open(self.CSV_file, 'a') as f:
                                    f.write(f"Added neighbor {received_data[0]}. Timestamp: {current_time}  \n") 
                                    f.write(f"Current neighbors: {self.neighbors}   \n") 
                                print(f"Added neighbor {received_data[0]}. Timestamp: {current_time}")
                                print(f"Current neighbors: {self.neighbors}") 
                            else:
                                # Update timestamp if drone already in list
                                self.withheld_knowledge[str(received_data[0])] = current_time
                                with open(self.CSV_file, 'a') as f:
                                    f.write(f"Updated timestamp for neighbor {received_data[0]}: {current_time}   \n")
                                print(f"Updated timestamp for neighbor {received_data[0]}: {current_time}")
                            self.log_hello_packet(received_data[0], self.drone_id, packet_type, current_time)
                        elif packet_type == self.MONITORING_PACKET_TYPE and self.mode == "Monitoring": 
                            received_data = struct.unpack(">fff", message.data[:12])
                            with open(self.Hello_msg, 'a') as file:
                                file.write(f"{current_time} - Monitoring Message received from {source_address} {self.drone_id}: {received_data[0]}, {received_data[1]}, {received_data[2]}  \n")
                            print(f"{current_time} - Monitoring Message received from {source_address} {self.drone_id}: {received_data[0]}, {received_data[1]}, {received_data[2]}")
                        elif packet_type == self.UPDATING_PACKET_TYPE and self.mode == "Updating": 
                            received_data = struct.unpack(">fff", message.data[:12])
                            time.sleep(self.waiting_msg_print_interval_sec)
                            if self.drone_type == "Coordinator":
                                with open(self.Hello_msg, 'a') as file:
                                    file.write("Coordinator received float data123: {}, {}, {}  \n".format(received_data[0], received_data[1], received_data[2] ))
                                # print("Coordinator received float data: {}, {}, {}".format(received_data[0], received_data[1], received_data[2]))
                                float_data1 = float(self.drone_id)
                                float_data2 = self.UPDATING_PACKET_TYPE  # Packet type: Updating
                                # float_data3 = float(self.counter)   
                                float_data3 = self.altitude
                                # Cancel the current token timer and start a new one
                                self.token_timer.cancel()
                                self.token_timer = threading.Timer(self.token_timeout, self.generate_token)
                                self.token_timer.start()
                                # Increment the counter after receiving data
                                self.counter += 1
                                # Print the current round and counter value for debugging
                                with open(self.Hello_msg, 'a') as file:
                                    file.write("Round completed. Counter value: {}  \n" .format(self.counter))
                                # print("Round completed. Counter value:", self.counter)
                            elif self.drone_type == "Router":
                                with open(self.Hello_msg, 'a') as file:
                                    file.write("Router received float data:  {}, {}, {}  \n".format(received_data[0], received_data[1], received_data[2]))
                                print("Router received float data:  {}, {}, {}".format(received_data[0], received_data[1], received_data[2]))
                                # Send data again after receiving
                                float_data1 = float(self.drone_id)
                                float_data2 = self.UPDATING_PACKET_TYPE  # Packet type: Updating
                                # float_data3 = received_data[2] 
                                float_data3 = self.altitude
                            self.transmit_to_next_hop(float_data1, float_data2, float_data3)
            except Exception as e:
                if "timeout" not in str(e):
                    print(f"Error in Monitoring mode: {e}")
            time.sleep(self.post_receive_process_interval_sec)
        

    def print_waiting_message(self):
        """
        Continuously print a waiting message to indicate the device is ready to receive messages.
        """
        while True:
            with open(self.Hello_msg, 'a') as testfile:
                testfile.write(f"Waiting for messages at {self.drone_id}...  \n")
            time.sleep(self.waiting_msg_print_interval_sec)

    def send_broadcast_messages_randomly(self):
        """
        Send broadcast messages at random intervals.
        """
        while True:
            if self.mode == "Monitoring":
                float_data1 = float(self.drone_id)
                float_data2 = self.MONITORING_PACKET_TYPE  # Packet type: Monitoring
                float_data3 = self.altitude   # Example data
                self.transmit_broadcast(float_data1, float_data2, float_data3)
            random_sleep = random.uniform(self.msg_send_random_min_sec, self.msg_send_random_max_sec) 
            time.sleep(random_sleep)

    def switch_mode_periodically(self):
        """
        Switch the mode of the drone every 60 seconds.
        """
        while True:
            time.sleep(self.mode_switch_interval) 
            self.mode = "Monitoring" if self.mode == "Updating" else "Updating"
            with open(self.Hello_msg, 'a') as file:#new111
                file.write(f"Mode switched to {self.mode} for {self.drone_id}  \n")
            
    def send_hello_messages_5sec(self):
        """
        Send hello messages every 5 seconds.
        """
        while True:
            self.transmit_hello()  
            time.sleep(self.hello_interval)  

    def euler_from_quaternion(self, x, y, z, w):
        """
        Convert a quaternion into euler angles (roll, pitch, yaw)
        roll is rotation around x in radians (counterclockwise)
        pitch is rotation around y in radians (counterclockwise)
        yaw is rotation around z in radians (counterclockwise)
        """
        t0 = +2.0 * (w * x + y * z)
        t1 = +1.0 - 2.0 * (x * x + y * y)
        roll_x = math.atan2(t0, t1)
     
        t2 = +2.0 * (w * y - z * x)
        t2 = +1.0 if t2 > +1.0 else t2
        t2 = -1.0 if t2 < -1.0 else t2
        pitch_y = math.asin(t2)
     
        t3 = +2.0 * (w * z + x * y)
        t4 = +1.0 - 2.0 * (y * y + z * z)
        yaw_z = math.atan2(t3, t4)
     
        return math.degrees(roll_x), math.degrees(pitch_y), math.degrees(yaw_z) # in radians

    def get_telemetry(self,consumer, drone_attitude_x, drone_attitude_y, drone_attitude_z, drone_attitude_w, gimbal_attitude_x, gimbal_attitude_y, gimbal_attitude_z, gimbal_attitude_w,gps_latitude, gps_longitude, gps_altitude, gps_satellites, altitude, tm):
        consumer.getSample(
            telemetry_binding.types.timespec(0, 0),
            telemetry_binding.Method.Latest,
        )
        current_time = datetime.now().strftime("%S")

        # convert Orientation into euler angles from quaternion
        drone_roll, drone_pitch, drone_yaw = self.euler_from_quaternion(float(drone_attitude_x), float(drone_attitude_y), float(drone_attitude_z), float(drone_attitude_w))
        with open(self.Path_data, 'a') as file:
            file.write("HIIIIIIIIIIIIII")
        gimbal_roll, gimbal_pitch, gimbal_yaw = self.euler_from_quaternion(float(gimbal_attitude_x), float(gimbal_attitude_y), float(gimbal_attitude_z), float(gimbal_attitude_w))

        data_string = f"{current_time},{altitude},{drone_roll},{drone_pitch},{drone_yaw},{gimbal_roll},{gimbal_pitch},{gimbal_yaw},{gps_latitude},{gps_longitude},{gps_altitude},{gps_satellites}\n"

        with open(self.Path_data, 'a') as file:
            file.write(data_string)
  
