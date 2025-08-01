#!/bin/sh

start(){
	systemctl start JGATEd
}

stop(){
	systemctl stop JGATEd
}

status(){
	systemctl status JGATEd
}

case $1 in
  start)
	rc=`/usr/local/mysql/bin/mysql -u nobody JGATE -h localhost -e "SELECT count(*) FROM clearing_date WHERE date(next_clearing_date) = current_date()" -Bs`
	if [ $rc -gt 0 ] ; then
		start
	else
		rc=`/usr/local/mysql/bin/mysql -u nobody JGATE -h localhost -e "SELECT count(*) FROM non_trading_days WHERE closed_for_trading = '2' AND date(date_non_trading) = current_date()" -Bs`
		if [ $rc -gt 0 ] ; then
			start
		fi
	fi
	;;
  force-start)
	start
	;;
  stop)
	stop
	;;
  status)
	rhstatus
	;;
  *)
	echo "Usage: $0 {start|stop|status|help}"
esac

exit $?

