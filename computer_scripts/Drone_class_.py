from digi.xbee.devices import XBeeDevice, RemoteXBeeDevice
from digi.xbee.models.address import XBee64BitAddress
import time
import random
from datetime import datetime
import threading
import struct
import asyncio
import os

class Drone:
    def __init__(self, port, baud_rate, drone_id, mode, drone_type, next_hop_address, mode_switch_interval, hello_interval, max_packets=0):
        self.mode = mode
        self.drone_type = drone_type
        self.xbee_radio = XBeeDevice(port, baud_rate)
        self.drone_id = drone_id
        self.xbee_radio.open()
        self.next_hop_address = next_hop_address
        self.create_csv()
        self.neighbors = []
        self.withheld_knowledge = {}
        self.mode_switch_interval = mode_switch_interval
        self.hello_interval = hello_interval
        self.msg_id = 0
        self.stop_flag = False
        self.max_packets = max_packets
        self.received_count = 0
        self.received_acks = set()
        self.sent_confirmed_count = 0
        self.recv_confirmed_count = 0
        self.token_sequence = 1  # Starting token sequence number
        self.last_token_time = 0

        threading.Thread(target=self.process_received_messages, daemon=True).start()
        threading.Thread(target=self.print_waiting_message, daemon=True).start()
        threading.Thread(target=self.send_broadcast_messages_randomly, daemon=True).start()
        threading.Thread(target=self.switch_mode_periodically, daemon=True).start()
        threading.Thread(target=self.send_hello_messages, daemon=True).start()
        threading.Thread(target=self.remove_inactive_neighbors, daemon=True).start()

        if self.drone_type == "Coordinator":
            self.token_timeout = 10  # Timeout in seconds for token to return
            self.token_timer = None
            self.start_token_ring()

    def start_token_ring(self):
        if self.drone_type == "Coordinator" and self.mode == "Updating":
            self.generate_token()

    def check_shutdown_conditions(self):
        print(f"[CHECK] Drone {self.drone_id} | Sent: {self.sent_confirmed_count}, Received: {self.recv_confirmed_count} | Max: {self.max_packets}")
        if self.max_packets != 0 and self.sent_confirmed_count >= self.max_packets and self.recv_confirmed_count >= self.max_packets:
            print(f"[SHUTDOWN] Drone {self.drone_id} reached max_packets={self.max_packets}. Shutting down...")
            self.stop_flag = True
            if self.mode == "Updating" and self.drone_type == "Coordinator":
                self.broadcast_shutdown_to_routers()
                if self.token_timer:
                    self.token_timer.cancel()
            self.xbee_radio.close()
            os._exit(0)

    def broadcast_shutdown_to_routers(self):
        print("[COORDINATOR] Broadcasting shutdown signal to all routers...")
        broadcast_device = RemoteXBeeDevice(self.xbee_radio, XBee64BitAddress.BROADCAST_ADDRESS)
        data_bytes = struct.pack(">ff", float(self.drone_id), 9.0)
        self.xbee_radio.send_data_async(broadcast_device, data_bytes)


    def create_csv(self):
        headers = ['Timestamp', 'Sender_ID', 'Drone_ID', 'Packet_Type']
        spaced_headers = ['{:<12}{:<12}{:<12}{:<12}'.format(*headers)]

    def log_hello_packet(self, sender_id, drone_id, packet_type, timestamp):
        new_row = '{:<12}{:<12}{:<12}{:<12}'.format(timestamp, f"{sender_id:.1f}", drone_id, f"{packet_type:.1f}")
        print(f"Logged Hello packet to CSV: {new_row}")

    def remove_inactive_neighbors(self):
        while not self.stop_flag:
            current_time = datetime.now()
            to_remove = []
            for neighbor, last_time in self.withheld_knowledge.items():
                time_difference = (current_time - datetime.strptime(last_time, "%S")).total_seconds()
                if time_difference < 60:
                    to_remove.append(neighbor)
            for neighbor in to_remove:
                self.neighbors.remove(neighbor)
                del self.withheld_knowledge[neighbor]
                print(f"Neighbor {neighbor} removed due to inactivity.")
            time.sleep(5)

    def generate_token(self):
        if self.mode == "Updating" and self.drone_type == "Coordinator":
            print(f"\n[TOKEN GENERATION] Coordinator {self.drone_id} generating token #{self.token_sequence}")
            self.last_token_time = time.time()
            
            float_data1 = float(self.drone_id)
            float_data2 = 2.0
            float_data3 = float(self.token_sequence)
            float_data4 = 5.12
            
            self.transmit_to_next_hop(float_data1, float_data2, float_data3, float_data4)
            self.sent_confirmed_count += 1  # Increment when token is sent
            print(f"[SEND CONFIRMED] Drone {self.drone_id} total: {self.sent_confirmed_count}")
            
            if self.token_timer:
                self.token_timer.cancel()
            self.token_timer = threading.Timer(self.token_timeout, self.handle_token_timeout)
            self.token_timer.start()

    def handle_token_timeout(self):
        if self.mode == "Updating" and self.drone_type == "Coordinator":
            print(f"[TOKEN TIMEOUT] Token #{self.token_sequence} not returned in time. Generating new token.")
            self.token_sequence += 1
            self.generate_token()

    def transmit_to_next_hop(self, data1, data2, data3, data4):
        try:
            data_bytes = struct.pack(">ffff", data1, data2, data3, data4)
            next_hop = RemoteXBeeDevice(self.xbee_radio, XBee64BitAddress.from_hex_string(self.next_hop_address))
            self.xbee_radio.send_data(next_hop, data_bytes)
            print(f"Data sent to next_hop: {data1}, {data2}, {data3}, msg_id: {int(data4)}")
        except Exception as e:
            print(f"Error in transmitting to next hop: {e}")

    def transmit_broadcast(self, data1, data2, data3, data4):
        current_time = datetime.now().strftime("%S")
        print(f"\n\n\n---------------------BROADCASTING\n{current_time} - Broadcasting message #{int(data4)} from Drone {self.drone_id}: '{(data1, data2, data3, data4)}'")
        broadcast_device = RemoteXBeeDevice(self.xbee_radio, XBee64BitAddress.BROADCAST_ADDRESS)
        data_bytes = struct.pack(">ffff", data1, data2, data3, data4)
        self.xbee_radio.send_data_async(broadcast_device, data_bytes)

    def transmit_hello(self):
        current_time = datetime.now().strftime("%S")
        float_data1 = float(self.drone_id)
        float_data2 = 3.0
        float_data3 = float(self.msg_id)
        print(f"\n\n\n------------------HELLO\n{current_time} - Hello from Drone {self.drone_id}: ({float_data1}, {float_data2}, hello_msg_id: {float_data3})")
        broadcast_device = RemoteXBeeDevice(self.xbee_radio, XBee64BitAddress.BROADCAST_ADDRESS)
        data_bytes = struct.pack(">ff", float_data1, float_data2)
        self.xbee_radio.send_data_async(broadcast_device, data_bytes)

    def process_received_messages(self):
        while not self.stop_flag:
            try:
                message = self.xbee_radio.read_data(1)
                if message is not None:
                    source_address = message.remote_device.get_64bit_addr()
                    current_time = datetime.now().strftime("%S")

                    if len(message.data) >= 8:
                        received_data = struct.unpack(">ff", message.data[:8])
                        packet_type = received_data[1]

                        # HELLO packet
                        if packet_type == 3.0:
                            print(f"\n{current_time} - Hello packet received from {source_address}, Drone {self.drone_id}: {received_data[0]}, {received_data[1]}")
                            sender_id = str(received_data[0])
                            if sender_id not in self.neighbors:
                                self.neighbors.append(sender_id)
                                self.withheld_knowledge[sender_id] = current_time
                                print(f"Added neighbor {sender_id}. Timestamp: {current_time}")
                            else:
                                self.withheld_knowledge[sender_id] = current_time
                                print(f"Updated timestamp for neighbor {sender_id}: {current_time}")
                            self.log_hello_packet(received_data[0], self.drone_id, packet_type, current_time)

                        # ACK packet
                        elif packet_type == 4.0 and len(message.data) >= 16:
                            ack_data = struct.unpack(">ffff", message.data[:16])
                            sender_id = int(ack_data[0])
                            acked_msg_id = int(ack_data[3])
                            self.received_acks.add(acked_msg_id)
                            print(f"[ACK RECEIVED] From Drone {sender_id}: msg_id {acked_msg_id}")

                        # MONITORING or UPDATING packet
                        elif packet_type in (1.0, 2.0) and len(message.data) >= 16:
                            received_data = struct.unpack(">ffff", message.data[:16])
                            sender_id = int(received_data[0])
                            packet_type = received_data[1]
                            token_seq = int(received_data[2])
                            original_sender = int(received_data[3])
                            self.recv_confirmed_count += 1
                            print(f"[RECEIVE CONFIRMED] Drone {self.drone_id} total: {self.recv_confirmed_count}")
                            self.check_shutdown_conditions()

                            if packet_type == 1.0:  # Monitoring mode
                                print("\n\n---------------------MONITORING")
                                print(f"[MONITORING] {current_time} - Msg from Drone {sender_id}: {received_data}")
                                self.received_count += 1

                            elif packet_type == 2.0 and self.mode == "Updating":
                                print("\n\n---------------------UPDATING")
                                print(f"\n[UPDATING] {current_time} - Token #{token_seq} from Drone {sender_id}")
                                
                                if self.drone_type == "Coordinator":
                                    if self.token_timer:
                                        self.token_timer.cancel()
                                    print(f"[TOKEN RETURNED] Token #{token_seq} completed full cycle")
                                    self.recv_confirmed_count += 1  # Increment when token returns
                                    print(f"[RECEIVE CONFIRMED] Drone {self.drone_id} total: {self.recv_confirmed_count}")
                                    self.token_sequence += 1
                                    time.sleep(1)
                                    self.generate_token()
                                else:
                                    time.sleep(1)
                                    float_data1 = float(self.drone_id)
                                    float_data2 = 2.0
                                    float_data3 = float(token_seq)
                                    float_data4 = float(original_sender)
                                    self.transmit_to_next_hop(float_data1, float_data2, float_data3, float_data4)
                                    self.sent_confirmed_count += 1
                                    print(f"[SEND CONFIRMED] Drone {self.drone_id} total: {self.sent_confirmed_count}")

                            self.send_ack(sender_id, token_seq if packet_type == 2.0 else self.msg_id)

                        elif packet_type == 9.0:
                            if self.drone_type == "Router":
                                print(f"[SHUTDOWN RECEIVED] Drone {self.drone_id} received shutdown signal from Coordinator.")
                                self.stop_flag = True
                                self.xbee_radio.close()
                                os._exit(0)


            except Exception as e:
                if "timeout" not in str(e):
                    print(f"Error in Monitoring mode: {e}")
            time.sleep(0.5)

    def print_waiting_message(self):
        while not self.stop_flag:
            print(f"Waiting for messages at Drone {self.drone_id}...")
            time.sleep(1)

    def send_broadcast_messages_randomly(self):
        while not self.stop_flag:
            if self.mode == "Monitoring":
                float_data1 = float(self.drone_id)
                float_data2 = 1.0
                float_data3 = 5.12
                self.msg_id += 1
                float_data4 = float(self.msg_id)
                self.transmit_with_ack(float_data1, float_data2, float_data3, float_data4)
                time.sleep(random.uniform(5, 10))

    def switch_mode_periodically(self):  
        while not self.stop_flag:
            time.sleep(self.mode_switch_interval)
            previous_mode = self.mode
            self.mode = "Monitoring" if self.mode == "Updating" else "Updating"
            print(f"\nMode switched to {self.mode} for Drone {self.drone_id}")
            
            if self.drone_type == "Coordinator" and self.mode == "Updating":
                self.start_token_ring()

            if previous_mode == "Monitoring" and self.mode == "Updating":
                print("Stopping broadcast messages while in Updating mode")

    def send_hello_messages(self):
        while not self.stop_flag:
            self.transmit_hello()
            time.sleep(self.hello_interval)

    def transmit_with_ack(self, data1, data2, data3, data4):
        expected_msg_id = int(data4)
        self.transmit_to_next_hop(data1, data2, data3, data4)

        start_time = time.time()
        while time.time() - start_time < 10:
            if expected_msg_id in self.received_acks:
                self.sent_confirmed_count += 1
                print(f"[SEND CONFIRMED] Drone {self.drone_id} total: {self.sent_confirmed_count}")
                self.check_shutdown_conditions()
                return
            time.sleep(0.1)
        
        print(f"No ACK received for msg_id {expected_msg_id}")
        self.sent_confirmed_count += 1
        print(f"[SEND COUNTED] Drone {self.drone_id} total: {self.sent_confirmed_count}")
        self.check_shutdown_conditions()

    def send_ack(self, to_sender_id, msg_id):
        try:
            print(f"[ACK SENDING] To Drone {to_sender_id} for msg_id {msg_id}")
            ack_data = struct.pack(">ffff", float(self.drone_id), 4.0, 5.12, float(msg_id))
            remote = RemoteXBeeDevice(self.xbee_radio, XBee64BitAddress.from_hex_string(self.next_hop_address))
            self.xbee_radio.send_data_async(remote, ack_data)
        except Exception as e:
            print(f"Error sending ACK to Drone {to_sender_id}: {e}")