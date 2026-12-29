; StrmCache Windows 安装包（Inno Setup 6）
; 构建前需先执行：pyinstaller --noconfirm --clean desktop\strmcache.spec
#ifndef MyAppVersion
  #define MyAppVersion "1.0.0"
#endif

#define MyAppName "StrmCache"
#define MyAppPublisher "Weang"
#define MyAppExeName "StrmCache.exe"

[Setup]
AppId={{8E3B7C1A-5D2F-4C8B-9F64-2A1D7E5C0B93}
AppName={#MyAppName}
AppVersion={#MyAppVersion}
AppPublisher={#MyAppPublisher}
DefaultDirName={localappdata}\Programs\StrmCache
DefaultGroupName={#MyAppName}
DisableProgramGroupPage=yes
PrivilegesRequired=lowest
OutputDir=..\dist\installer
OutputBaseFilename=StrmCache-Setup-{#MyAppVersion}-win-x64
SetupIconFile=assets\icon.ico
UninstallDisplayIcon={app}\{#MyAppExeName}
Compression=lzma2
SolidCompression=yes
WizardStyle=modern
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
CloseApplications=yes

[Languages]
Name: "english"; MessagesFile: "compiler:Default.isl"

[Tasks]
Name: "desktopicon"; Description: "{cm:CreateDesktopIcon}"; GroupDescription: "{cm:AdditionalIcons}"; Flags: unchecked

[Files]
Source: "..\dist\StrmCache\{#MyAppExeName}"; DestDir: "{app}"; Flags: ignoreversion
Source: "..\dist\StrmCache\_internal\*"; DestDir: "{app}\_internal"; Flags: ignoreversion recursesubdirs createallsubdirs

[Icons]
Name: "{group}\{#MyAppName}"; Filename: "{app}\{#MyAppExeName}"
Name: "{autodesktop}\{#MyAppName}"; Filename: "{app}\{#MyAppExeName}"; Tasks: desktopicon

[Run]
Filename: "{app}\{#MyAppExeName}"; Description: "启动 StrmCache"; Flags: nowait postinstall skipifsilent
