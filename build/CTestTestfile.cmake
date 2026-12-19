# CMake generated Testfile for 
# Source directory: /home/technomad/Documents/repos/Madrox/gpu-load-balancer
# Build directory: /home/technomad/Documents/repos/Madrox/build
# 
# This file includes the relevant testing commands required for 
# testing this directory and lists subdirectories to be tested as well.
add_test([=[scheduler_unit_test]=] "/home/technomad/Documents/repos/Madrox/build/scheduler_unit_test")
set_tests_properties([=[scheduler_unit_test]=] PROPERTIES  _BACKTRACE_TRIPLES "/home/technomad/Documents/repos/Madrox/gpu-load-balancer/CMakeLists.txt;78;add_test;/home/technomad/Documents/repos/Madrox/gpu-load-balancer/CMakeLists.txt;0;")
add_test([=[postgres_reservation_test]=] "/home/technomad/Documents/repos/Madrox/build/postgres_reservation_test")
set_tests_properties([=[postgres_reservation_test]=] PROPERTIES  SKIP_RETURN_CODE "77" _BACKTRACE_TRIPLES "/home/technomad/Documents/repos/Madrox/gpu-load-balancer/CMakeLists.txt;82;add_test;/home/technomad/Documents/repos/Madrox/gpu-load-balancer/CMakeLists.txt;0;")
