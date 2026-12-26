; Inno Setup script for GemBridge Studio
#define MyAppName "GemBridge Studio"
#define MyAppVersion "0.3.2"
#define MyAppExe "GemBridge.exe"
#define MyRepo "https://github.com/ShiningSugar35/GemBridgeStudio"

[Setup]
AppId={{6F1B6E5A-2D3C-4B7E-9A11-7C5E1F0A9D42}
AppName={#MyAppName}
AppVersion={#MyAppVersion}
AppVerName={#MyAppName} {#MyAppVersion}
AppPublisher=ShiningSugar35
AppPublisherURL={#MyRepo}
AppSupportURL={#MyRepo}
AppUpdatesURL={#MyRepo}
DefaultDirName={localappdata}\Programs\GemBridge Studio
DefaultGroupName=GemBridge Studio
DisableProgramGroupPage=yes
DisableWelcomePage=no
PrivilegesRequired=lowest
PrivilegesRequiredOverridesAllowed=dialog
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
OutputDir=..\dist
OutputBaseFilename=GemBridgeStudio-Setup-{#MyAppVersion}
SetupIconFile=..\src\gembridge\ui\gembridge.ico
UninstallDisplayIcon={app}\{#MyAppExe}
Compression=lzma2/max
SolidCompression=yes
WizardStyle=modern
CloseApplications=yes
RestartApplications=no
UsePreviousAppDir=no
AllowNoIcons=yes

[Languages]
Name: "chinese"; MessagesFile: "ChineseSimplified.isl"

[Tasks]
Name: "desktopicon"; Description: "创建桌面快捷方式"; GroupDescription: "附加任务："; Flags: unchecked

[Files]
Source: "..\dist\stage-{#MyAppVersion}\*"; DestDir: "{app}"; Flags: ignoreversion recursesubdirs createallsubdirs

[Icons]
Name: "{group}\GemBridge Studio"; Filename: "{app}\{#MyAppExe}"
Name: "{autodesktop}\GemBridge Studio"; Filename: "{app}\{#MyAppExe}"; Tasks: desktopicon

[Run]
Filename: "{app}\{#MyAppExe}"; Description: "启动 GemBridge Studio"; Flags: nowait postinstall skipifsilent

[Code]
procedure OpenRepo(Sender: TObject);
var
  ErrCode: Integer;
begin
  ShellExec('open', '{#MyRepo}', '', '', SW_SHOWNORMAL, ewNoWait, ErrCode);
end;

procedure InitializeWizard;
var
  RepoLink: TNewStaticText;
begin
  RepoLink := TNewStaticText.Create(WizardForm);
  RepoLink.Parent := WizardForm.WelcomePage;
  RepoLink.Left := WizardForm.WelcomeLabel2.Left;
  RepoLink.Top := WizardForm.WelcomeLabel2.Top + WizardForm.WelcomeLabel2.Height + 12;
  RepoLink.Caption := '项目 GitHub 地址：{#MyRepo}（点击打开）';
  RepoLink.Font.Color := clBlue;
  RepoLink.Font.Style := [fsUnderline];
  RepoLink.OnClick := @OpenRepo;
end;









