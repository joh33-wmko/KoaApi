#!/bin/sh

if [ "$1" != "start" ] && [ "$1" != "stop" ]
then
    echo "run.csh start/stop"
    exit
fi

MYPATH=`dirname $0`
CDATE=`date +%Y%m%d`
LOGFILE="/log/KoaApi-$CDATE.log"
CMD="/usr/local/anaconda3/bin/python $MYPATH/manager.py koa $1 >> $LOGFILE 2>&1"
echo $CMD
eval "$CMD"
