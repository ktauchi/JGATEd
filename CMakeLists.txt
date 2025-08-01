cmake_minimum_required(VERSION 2.8)

SET(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -g")
#SET(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -D__FILE__='\"$(notdir $<)\"'")
#SET(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -D__FILE__='\"$(basename $(notdir $<))\"'")
SET(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wno-builtin-macro-redefined")
SET(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -D__FILE__='\"$(basename $(notdir $@))\"'")

# RVO 有効化のため、c++11以上
# scl enable devtoolset-x bash
SET(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++17")
#SET(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++11")
#SET(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++0x")

#### BOOST
SET(BOOST_DIR /usr/local/src/boost_1_84_0)
INCLUDE(cmake/boost.cmake)

# https://www.boost.org/doc/libs/1_70_0/doc/html/program_options.html
ADD_LIBRARY(boost_program_options OBJECT
	${BOOST_PROGRAM_OPTIONS}
)
#ADD_LIBRARY(boost_system OBJECT
#	${BOOST_SYSTEM}
#)
#ADD_LIBRARY(boost_filesystem OBJECT
#	${BOOST_FILESYSTEM}
#)

# https://www.boost.org/doc/libs/1_70_0/libs/regex/doc/html/index.html
ADD_LIBRARY(boost_regex OBJECT
	${BOOST_REGEX}
)
#ADD_LIBRARY(boost_date_time OBJECT
#	${BOOST_DATE_TIME}
#)

#### APR
SET(APR_DIR /usr/local/apr)
INCLUDE(cmake/apr.cmake)

#### ICU
#SET(ICU_CONFIG /usr/bin/icu-config-64)
#INCLUDE(cmake/icu.cmake)

SET(INC inc)
SET(SRC src)
SET(LIB oapi)

INCLUDE_DIRECTORIES(
	${INC}
	${BOOST_DIR}
	${APR_INCLUDES}
)

#### JGATEd ####
SET(JGATEd JGATEd)
ADD_EXECUTABLE(${JGATEd}
	${SRC}/main.cpp
	${SRC}/JGATE.cpp
	${SRC}/NatsPub.cpp
	$<TARGET_OBJECTS:boost_program_options>
	#$<TARGET_OBJECTS:boost_system>
	#$<TARGET_OBJECTS:boost_filesystem>
	$<TARGET_OBJECTS:boost_regex>
	#$<TARGET_OBJECTS:boost_date_time>
)

TARGET_LINK_LIBRARIES(${JGATEd}
	pthread
	tbb
	tbbmalloc
	${APR_LIBS}
	${APU_LIBS}
	-L/usr/local/lib64 log4cxx
	nats
	#uv
	${LIB}
	#-L/usr/local/ssl/lib ssl
	z
)

ADD_EXECUTABLE(rvo
	${SRC}/rvo.cpp
)

TARGET_LINK_LIBRARIES(rvo
	tbb
	tbbmalloc
)

#### bbhiked ####
#SET(bbhiked bbhiked)
#ADD_EXECUTABLE(${bbhiked}
	#${bbhiked}.cpp
	#bbclient.cpp
	#
	#$<TARGET_OBJECTS:boost_program_options>
	#$<TARGET_OBJECTS:boost_system>
	#$<TARGET_OBJECTS:boost_filesystem>
	#$<TARGET_OBJECTS:boost_regex>
	#$<TARGET_OBJECTS:boost_date_time>
#)
#
#TARGET_LINK_LIBRARIES(${bbhiked}
	#pthread
	#rt
	#m
	#tbb
	#tbbmalloc
	#${APR_LIBS}
	#${APU_LIBS}
	#log4cxx
	#mosquitto
	##${ICU_LIBS}
#)

