@echo off
rem Syntax-check mod_nats sources with MSVC /Zs against a stub of the
rem FreeSWITCH API surface (tests/fs-stub). Catches syntax and type errors
rem introduced by edits; it does NOT validate FreeSWITCH semantics.
rem Usage: run from a VS x64 Native Tools prompt, or pass the path to
rem vcvars64.bat as the first argument.
setlocal
if not "%~1"=="" call "%~1" >nul 2>&1

set SRC=mod_nats.c nats_conn.c nats_proto.c nats_methods.c nats_events.c
set INC=/Itests\fs-stub /I"D:\git_repo\freeswitch\src\include" /I"D:\git_repo\nats.c\src"
set DEF=/DNATS_DECLARE_NOTHING /DCJSON_HIDE_SYMBOLS

set FAILED=0
for %%F in (%SRC%) do (
  echo === %%F ===
  cl /nologo /Zs /c /W3 %INC% %DEF% %%F
  if errorlevel 1 set FAILED=1
)
if %FAILED%==1 ( echo SYNTAX CHECK FAILED & exit /b 1 )
echo ALL SOURCES PASSED SYNTAX CHECK
exit /b 0
